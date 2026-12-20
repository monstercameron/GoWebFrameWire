// Package pgjob implements an explicit PostgreSQL durable job queue.
// The application owns schema installation, transactions and worker lifecycle.
package pgjob

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"strings"
	"time"
)

// Schema creates the durable job table in the connection's current schema.
// Queue never runs DDL; every pool used with it must share a search_path.
const Schema = `CREATE TABLE wire_jobs (
	scope text NOT NULL CHECK (scope <> ''),
	job_key text NOT NULL CHECK (job_key <> ''),
	scheduled_at timestamptz NOT NULL,
	run_at timestamptz NOT NULL,
	payload bytea NOT NULL CHECK (octet_length(payload) <= 1048576),
	attempts integer NOT NULL DEFAULT 0 CHECK (attempts >= 0),
	lease_generation bigint NOT NULL DEFAULT 0 CHECK (lease_generation >= 0),
	lease_owner text NOT NULL DEFAULT '',
	lease_until timestamptz,
	completed_at timestamptz,
	terminal boolean NOT NULL DEFAULT false,
	terminal_reason text NOT NULL DEFAULT '',
	PRIMARY KEY (scope, job_key),
	CHECK (NOT terminal OR completed_at IS NULL),
	CHECK ((lease_until IS NULL) = (lease_owner = ''))
)`

// DueIndex creates the partial index used to claim ready jobs.
const DueIndex = `CREATE INDEX wire_jobs_due ON wire_jobs (run_at, lease_until)
	WHERE completed_at IS NULL AND NOT terminal`

// MaxPayloadBytes bounds one durable job payload.
const MaxPayloadBytes = 1 << 20

// Queue operates on a caller-owned PostgreSQL pool and never starts workers.
type Queue struct {
	db          *sql.DB
	maxAttempts int
	retryBase   time.Duration
	retryMax    time.Duration
}

// New creates a queue over db. Attempts include the initial delivery. Retry
// delays double up to retryMax; schema installation remains the caller's job.
func New(db *sql.DB, maxAttempts int, retryBase, retryMax time.Duration) (*Queue, error) {
	if db == nil {
		return nil, errors.New("pgjob: database pool is required")
	}
	if maxAttempts < 1 || maxAttempts > math.MaxInt32 {
		return nil, errors.New("pgjob: max attempts must be a positive 32-bit integer")
	}
	if retryBase < time.Millisecond || retryMax < retryBase || retryMax > 365*24*time.Hour {
		return nil, errors.New("pgjob: retry delays are invalid")
	}
	return &Queue{db: db, maxAttempts: maxAttempts, retryBase: retryBase, retryMax: retryMax}, nil
}

// Job is a claimed delivery. Scope and Key form its idempotency identity.
// Generation fences all mutations from earlier leases.
type Job struct {
	Scope      string
	Key        string
	Worker     string
	Payload    []byte
	Attempt    int
	Generation int64
	LeaseUntil time.Time
}

// Enqueue inserts work in tx, so the job commits or rolls back with application
// writes. Reusing a scoped key with identical bytes and schedule is idempotent;
// changing either returns ErrKeyConflict.
func (q *Queue) Enqueue(ctx context.Context, tx *sql.Tx, scope, key string, runAt time.Time, payload []byte) error {
	if err := q.valid(); err != nil {
		return err
	}
	if ctx == nil || tx == nil {
		return errors.New("pgjob: context and transaction are required")
	}
	if strings.TrimSpace(scope) != scope || scope == "" || len(scope) > 256 || strings.TrimSpace(key) != key || key == "" || len(key) > 512 {
		return errors.New("pgjob: scope and key are invalid")
	}
	if runAt.IsZero() || len(payload) > MaxPayloadBytes {
		return errors.New("pgjob: schedule or payload is invalid")
	}
	runAt = runAt.Round(time.Microsecond)
	if payload == nil {
		payload = []byte{}
	}
	_, err := tx.ExecContext(ctx, `INSERT INTO wire_jobs (scope, job_key, scheduled_at, run_at, payload)
		VALUES ($1::text, $2::text, $3::timestamptz, $3::timestamptz, $4::bytea)
		ON CONFLICT (scope, job_key) DO NOTHING`, scope, key, runAt, payload)
	if err != nil {
		return fmt.Errorf("pgjob: enqueue: %w", err)
	}
	var savedRunAt time.Time
	var savedPayload []byte
	err = tx.QueryRowContext(ctx, `SELECT scheduled_at, payload FROM wire_jobs WHERE scope = $1::text AND job_key = $2::text`, scope, key).Scan(&savedRunAt, &savedPayload)
	if err != nil {
		return fmt.Errorf("pgjob: verify enqueue: %w", err)
	}
	if !savedRunAt.Equal(runAt) || !bytes.Equal(savedPayload, payload) {
		return ErrKeyConflict
	}
	return nil
}

// Claim atomically leases one due job using the database clock and SKIP LOCKED.
// Expired final attempts are retained as terminal failures before another row
// is claimed. sql.ErrNoRows means no work is ready.
func (q *Queue) Claim(ctx context.Context, worker string, lease time.Duration) (Job, error) {
	return q.claim(ctx, worker, lease, false)
}

// ClaimOrdered leases only the first unfinished key in each scope, in byte
// order. A locked, delayed or leased predecessor blocks its own scope until
// completion or terminal failure. Producers must commit keys in increasing
// order per scope. Use a dedicated queue with only ordered consumers.
func (q *Queue) ClaimOrdered(ctx context.Context, worker string, lease time.Duration) (Job, error) {
	return q.claim(ctx, worker, lease, true)
}

func (q *Queue) claim(ctx context.Context, worker string, lease time.Duration, ordered bool) (Job, error) {
	if err := q.valid(); err != nil {
		return Job{}, err
	}
	if ctx == nil || strings.TrimSpace(worker) != worker || worker == "" || len(worker) > 256 || lease < time.Millisecond || lease > 24*time.Hour {
		return Job{}, errors.New("pgjob: claim arguments are invalid")
	}
	tx, err := q.db.BeginTx(ctx, nil)
	if err != nil {
		return Job{}, fmt.Errorf("pgjob: begin claim: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	_, err = tx.ExecContext(ctx, `WITH exhausted AS (
		SELECT scope, job_key FROM wire_jobs
		WHERE completed_at IS NULL AND NOT terminal AND attempts >= $1
		AND lease_until <= clock_timestamp()
		ORDER BY lease_until, scope, job_key
		LIMIT 100
		FOR UPDATE SKIP LOCKED
	) UPDATE wire_jobs AS j SET terminal = true,
		terminal_reason = 'lease expired after final attempt', lease_until = NULL, lease_owner = ''
		FROM exhausted AS e WHERE j.scope = e.scope AND j.job_key = e.job_key`, q.maxAttempts)
	if err != nil {
		return Job{}, fmt.Errorf("pgjob: expire exhausted lease: %w", err)
	}
	var job Job
	err = tx.QueryRowContext(ctx, `WITH candidate AS (
		SELECT scope, job_key FROM wire_jobs AS due
		WHERE completed_at IS NULL AND NOT terminal AND attempts < $1
		AND run_at <= clock_timestamp()
		AND (lease_until IS NULL OR lease_until <= clock_timestamp())
		AND (NOT $4::boolean OR NOT EXISTS (
			SELECT 1 FROM wire_jobs AS earlier
			WHERE earlier.scope = due.scope AND earlier.completed_at IS NULL
			AND NOT earlier.terminal AND earlier.job_key COLLATE "C" < due.job_key COLLATE "C"
		))
		ORDER BY run_at, scope, job_key
		LIMIT 1 FOR UPDATE SKIP LOCKED
	), claimed AS (
		UPDATE wire_jobs AS j SET attempts = j.attempts + 1,
			lease_generation = j.lease_generation + 1,
			lease_owner = $3::text,
			lease_until = clock_timestamp() + ($2::double precision * interval '1 microsecond')
		FROM candidate AS c WHERE j.scope = c.scope AND j.job_key = c.job_key
		RETURNING j.scope, j.job_key, j.lease_owner, j.payload, j.attempts, j.lease_generation, j.lease_until
	) SELECT scope, job_key, lease_owner, payload, attempts, lease_generation, lease_until FROM claimed`,
		q.maxAttempts, lease.Microseconds(), worker, ordered).Scan(&job.Scope, &job.Key, &job.Worker, &job.Payload, &job.Attempt, &job.Generation, &job.LeaseUntil)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			// Persist exhausted leases even when there is no new work to return.
			if commitErr := tx.Commit(); commitErr != nil {
				return Job{}, fmt.Errorf("pgjob: commit lease cleanup: %w", commitErr)
			}
			return Job{}, err
		}
		return Job{}, fmt.Errorf("pgjob: claim: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return Job{}, fmt.Errorf("pgjob: commit claim: %w", err)
	}
	return job, nil
}

// Ack completes only the currently leased generation.
func (q *Queue) Ack(ctx context.Context, scope, key string, generation int64) error {
	if err := q.valid(); err != nil {
		return err
	}
	if ctx == nil || generation <= 0 {
		return errors.New("pgjob: acknowledgement is invalid")
	}
	res, err := q.db.ExecContext(ctx, `UPDATE wire_jobs SET completed_at = clock_timestamp(), lease_until = NULL, lease_owner = ''
		WHERE scope = $1 AND job_key = $2 AND lease_generation = $3 AND lease_until > clock_timestamp()
		AND completed_at IS NULL AND NOT terminal`, scope, key, generation)
	return q.fenced("acknowledge", res, err)
}

// Renew extends a live lease only when its generation still owns the job.
func (q *Queue) Renew(ctx context.Context, scope, key string, generation int64, lease time.Duration) (time.Time, error) {
	if err := q.valid(); err != nil {
		return time.Time{}, err
	}
	if ctx == nil || generation <= 0 || lease < time.Millisecond || lease > 24*time.Hour {
		return time.Time{}, errors.New("pgjob: renewal is invalid")
	}
	var until time.Time
	err := q.db.QueryRowContext(ctx, `UPDATE wire_jobs SET lease_until = clock_timestamp() + ($1::double precision * interval '1 microsecond')
		WHERE scope = $2 AND job_key = $3 AND lease_generation = $4 AND lease_until > clock_timestamp()
		AND completed_at IS NULL AND NOT terminal RETURNING lease_until`, lease.Microseconds(), scope, key, generation).Scan(&until)
	if errors.Is(err, sql.ErrNoRows) {
		return time.Time{}, ErrLeaseLost
	}
	if err != nil {
		return time.Time{}, fmt.Errorf("pgjob: renew: %w", err)
	}
	return until, nil
}

// Fail schedules a bounded retry or stores a terminal outcome. Stop marks the
// job terminal immediately; otherwise the final failed attempt is terminal.
func (q *Queue) Fail(ctx context.Context, scope, key string, generation int64, cause error) error {
	if err := q.valid(); err != nil {
		return err
	}
	if ctx == nil || generation <= 0 || cause == nil {
		return errors.New("pgjob: failure is invalid")
	}
	stop := errors.Is(cause, ErrStop)
	reason := "job stopped by worker"
	if !stop {
		reason = "retry budget exhausted"
	}
	base, capDelay := q.retryBase.Microseconds(), q.retryMax.Microseconds()
	res, err := q.db.ExecContext(ctx, `UPDATE wire_jobs SET
		terminal = ($5 OR attempts >= $6), terminal_reason = CASE WHEN $5 OR attempts >= $6 THEN $7 ELSE '' END,
		run_at = CASE WHEN $5 OR attempts >= $6 THEN run_at ELSE clock_timestamp() +
			(LEAST($3::numeric * power(2::numeric, LEAST(attempts - 1, 30)), $4::numeric)::double precision * interval '1 microsecond') END,
		lease_until = NULL, lease_owner = ''
		WHERE scope = $1 AND job_key = $2 AND lease_generation = $8 AND lease_until > clock_timestamp()
		AND completed_at IS NULL AND NOT terminal`, scope, key, base, capDelay, stop, q.maxAttempts, reason, generation)
	return q.fenced("fail", res, err)
}

// ErrKeyConflict reports reuse of a scoped key with different work.
var ErrKeyConflict = errors.New("pgjob: idempotency key conflicts with existing job")

// ErrLeaseLost reports that a lease expired or was superseded.
var ErrLeaseLost = errors.New("pgjob: lease lost")

// ErrStop marks a worker failure as terminal and disables retries.
var ErrStop = errors.New("pgjob: terminal stop")

// Stop wraps cause to disable retries for a job.
func Stop(cause error) error {
	if cause == nil {
		return ErrStop
	}
	return fmt.Errorf("%w: %w", ErrStop, cause)
}

func (q *Queue) valid() error {
	if q == nil || q.db == nil {
		return errors.New("pgjob: queue is unavailable")
	}
	return nil
}

func (q *Queue) fenced(op string, res sql.Result, err error) error {
	if err != nil {
		return fmt.Errorf("pgjob: %s: %w", op, err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("pgjob: confirm %s: %w", op, err)
	}
	if n != 1 {
		return ErrLeaseLost
	}
	return nil
}
