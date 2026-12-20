package pgjob

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/monstercameron/GoWebFrameWire/providers/sql/internal/pgtest"
	"github.com/monstercameron/GoWebFrameWire/providers/sql/postgres"
)

func TestSchemaAndConstructor(t *testing.T) {
	if !strings.Contains(Schema, "CREATE TABLE wire_jobs (") || strings.Contains(Schema, "CREATE SCHEMA") {
		t.Fatalf("Schema got %q, want one unqualified CREATE TABLE statement", Schema)
	}
	if !strings.Contains(DueIndex, "CREATE INDEX wire_jobs_due ON wire_jobs") {
		t.Fatalf("DueIndex got %q, want the due index statement", DueIndex)
	}
	if _, err := New(nil, 3, time.Second, time.Minute); err == nil {
		t.Fatal("got nil error for nil pool")
	}
	if _, err := New(&sql.DB{}, 0, time.Second, time.Minute); err == nil {
		t.Fatal("got nil error for zero attempts")
	}
}

func TestPostgresDurableQueue(t *testing.T) {
	dsn := pgtest.DSN(t)
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	poolA, err := postgres.Open(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = poolA.Close() })
	poolB, err := postgres.Open(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = poolB.Close() })
	poolA.SetMaxOpenConns(4)
	poolB.SetMaxOpenConns(4)
	if _, err := poolA.ExecContext(ctx, Schema); err != nil {
		t.Fatal(err)
	}
	if _, err := poolA.ExecContext(ctx, DueIndex); err != nil {
		t.Fatal(err)
	}
	qa, err := New(poolA, 2, time.Hour, 2*time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	qb, err := New(poolB, 2, time.Hour, 2*time.Hour)
	if err != nil {
		t.Fatal(err)
	}

	t.Run("enqueue rollback and nil payload", func(t *testing.T) {
		scope := testScope(t)
		cleanupScope(t, poolA, scope)
		runAt := time.Now().Add(-time.Second)
		tx, err := poolA.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		if err := qa.Enqueue(ctx, tx, scope, "rolled-back", runAt, []byte("payload")); err != nil {
			_ = tx.Rollback()
			t.Fatal(err)
		}
		if err := tx.Rollback(); err != nil {
			t.Fatal(err)
		}
		tx, err = poolB.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		if err := qb.Enqueue(ctx, tx, scope, "rolled-back", runAt, []byte("different")); err != nil {
			_ = tx.Rollback()
			t.Fatalf("enqueue after rollback got %v, want success", err)
		}
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
		rolledBack, err := qb.Claim(ctx, "worker-rollback", time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		if rolledBack.Key != "rolled-back" {
			t.Fatalf("claimed after rollback got %q, want rolled-back", rolledBack.Key)
		}
		if err := qb.Ack(ctx, scope, rolledBack.Key, rolledBack.Generation); err != nil {
			t.Fatal(err)
		}
		if err := enqueue(ctx, qa, poolA, scope, "empty", nil, runAt); err != nil {
			t.Fatal(err)
		}
		job, err := qa.Claim(ctx, "worker-empty", time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		if job.Key != "empty" || job.Worker != "worker-empty" || job.Payload == nil || len(job.Payload) != 0 {
			t.Fatalf("claimed job got %+v, want worker identity and empty non-nil payload", job)
		}
	})

	t.Run("competing claims are serialized and generations fence old workers", func(t *testing.T) {
		scope := testScope(t)
		cleanupScope(t, poolA, scope)
		if err := enqueue(ctx, qa, poolA, scope, "fence", []byte("work"), time.Now().Add(-time.Second)); err != nil {
			t.Fatal(err)
		}
		first, err := qa.Claim(ctx, "worker-a", time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		if first.Scope != scope || first.Key != "fence" || first.Attempt != 1 || first.Generation != 1 || first.Worker != "worker-a" {
			t.Fatalf("first claim got %+v", first)
		}
		if _, err := qb.Claim(ctx, "worker-b", time.Minute); !errors.Is(err, sql.ErrNoRows) {
			t.Fatalf("competing claim got %v, want no rows", err)
		}
		if _, err := poolA.ExecContext(ctx, "UPDATE wire_jobs SET lease_until = clock_timestamp() - interval '1 second' WHERE scope = $1 AND job_key = 'fence'", scope); err != nil {
			t.Fatal(err)
		}
		second, err := qb.Claim(ctx, "worker-b", time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		if second.Attempt != 2 || second.Generation != 2 || second.Worker != "worker-b" {
			t.Fatalf("reclaimed job got %+v, want attempt/generation 2 and worker-b", second)
		}
		if err := qa.Ack(ctx, scope, "fence", first.Generation); !errors.Is(err, ErrLeaseLost) {
			t.Fatalf("stale ack got %v, want ErrLeaseLost", err)
		}
		if _, err := qa.Renew(ctx, scope, "fence", first.Generation, time.Minute); !errors.Is(err, ErrLeaseLost) {
			t.Fatalf("stale renewal got %v, want ErrLeaseLost", err)
		}
		if err := qb.Ack(ctx, scope, "fence", second.Generation); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("retry schedule preserves original idempotency schedule and redacts errors", func(t *testing.T) {
		scope := testScope(t)
		cleanupScope(t, poolA, scope)
		scheduled := time.Now().Add(-time.Second).Round(time.Microsecond)
		payload := []byte("retry")
		if err := enqueue(ctx, qa, poolA, scope, "retry", payload, scheduled); err != nil {
			t.Fatal(err)
		}
		first, err := qa.Claim(ctx, "retry-worker", time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		secret := errors.New("private diagnostic must not persist")
		if err := qa.Fail(ctx, first.Scope, first.Key, first.Generation, secret); err != nil {
			t.Fatal(err)
		}
		if err := enqueue(ctx, qb, poolB, scope, "retry", payload, scheduled); err != nil {
			t.Fatalf("same original idempotency tuple after retry got %v, want success", err)
		}
		if err := enqueue(ctx, qb, poolB, scope, "retry", payload, scheduled.Add(time.Second)); !errors.Is(err, ErrKeyConflict) {
			t.Fatalf("changed scheduled time got %v, want ErrKeyConflict", err)
		}
		var savedReason string
		var savedSchedule time.Time
		if err := poolB.QueryRowContext(ctx, "SELECT terminal_reason, scheduled_at FROM wire_jobs WHERE scope = $1 AND job_key = 'retry'", scope).Scan(&savedReason, &savedSchedule); err != nil {
			t.Fatal(err)
		}
		if savedReason != "" || !savedSchedule.Equal(scheduled) {
			t.Fatalf("retry row got reason %q schedule %v, want redacted active retry and %v", savedReason, savedSchedule, scheduled)
		}
	})

	t.Run("retry exhaustion, expired final lease and Stop are terminal", func(t *testing.T) {
		scope := testScope(t)
		cleanupScope(t, poolA, scope)
		if err := enqueue(ctx, qa, poolA, scope, "exhaust", []byte("retry"), time.Now().Add(-time.Second)); err != nil {
			t.Fatal(err)
		}
		first, err := qa.Claim(ctx, "worker-a", time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		if err := qa.Fail(ctx, first.Scope, first.Key, first.Generation, errors.New("transient")); err != nil {
			t.Fatal(err)
		}
		if _, err := poolA.ExecContext(ctx, "UPDATE wire_jobs SET run_at = clock_timestamp() - interval '1 second' WHERE scope = $1 AND job_key = 'exhaust'", scope); err != nil {
			t.Fatal(err)
		}
		last, err := qb.Claim(ctx, "worker-b", time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		if last.Attempt != 2 || last.Worker != "worker-b" {
			t.Fatalf("last attempt got %+v, want attempt 2 owned by worker-b", last)
		}
		if err := qb.Fail(ctx, last.Scope, last.Key, last.Generation, errors.New("secret final detail")); err != nil {
			t.Fatal(err)
		}
		if _, err := qa.Claim(ctx, "worker-a", time.Minute); !errors.Is(err, sql.ErrNoRows) {
			t.Fatalf("claim exhausted job got %v, want no rows", err)
		}
		var reason string
		if err := poolB.QueryRowContext(ctx, "SELECT terminal_reason FROM wire_jobs WHERE scope = $1 AND job_key = 'exhaust'", scope).Scan(&reason); err != nil {
			t.Fatal(err)
		}
		if reason != "retry budget exhausted" {
			t.Fatalf("exhausted reason got %q, want generic redacted reason", reason)
		}

		oneAttempt, err := New(poolA, 1, time.Millisecond, time.Millisecond)
		if err != nil {
			t.Fatal(err)
		}
		if err := enqueue(ctx, oneAttempt, poolA, scope, "expired-final", []byte("once"), time.Now().Add(-time.Second)); err != nil {
			t.Fatal(err)
		}
		_, err = oneAttempt.Claim(ctx, "worker-expired", time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := poolA.ExecContext(ctx, "UPDATE wire_jobs SET lease_until = clock_timestamp() - interval '1 second' WHERE scope = $1 AND job_key = 'expired-final'", scope); err != nil {
			t.Fatal(err)
		}
		if _, err := oneAttempt.Claim(ctx, "worker-cleanup", time.Minute); !errors.Is(err, sql.ErrNoRows) {
			t.Fatalf("claim after expired final lease got %v, want no rows", err)
		}
		var terminal bool
		if err := poolB.QueryRowContext(ctx, "SELECT terminal FROM wire_jobs WHERE scope = $1 AND job_key = 'expired-final'", scope).Scan(&terminal); err != nil || !terminal {
			t.Fatalf("expired lease terminal state got (%t, %v), want (true, nil)", terminal, err)
		}

		if err := enqueue(ctx, qa, poolA, scope, "stop", []byte("stop"), time.Now().Add(-time.Second)); err != nil {
			t.Fatal(err)
		}
		stopped, err := qa.Claim(ctx, "worker-stop", time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		if err := qa.Fail(ctx, stopped.Scope, stopped.Key, stopped.Generation, Stop(errors.New("operator secret"))); err != nil {
			t.Fatal(err)
		}
		if _, err := qb.Claim(ctx, "worker-b", time.Minute); !errors.Is(err, sql.ErrNoRows) {
			t.Fatalf("claim stopped job got %v, want no rows", err)
		}
		if err := poolB.QueryRowContext(ctx, "SELECT terminal_reason FROM wire_jobs WHERE scope = $1 AND job_key = 'stop'", scope).Scan(&reason); err != nil {
			t.Fatal(err)
		}
		if reason != "job stopped by worker" {
			t.Fatalf("stopped reason got %q, want generic redacted reason", reason)
		}
	})

	t.Run("exhausted lease cleanup is bounded and skips locked rows", func(t *testing.T) {
		scope := testScope(t)
		cleanupScope(t, poolA, scope)
		oneAttempt, err := New(poolA, 1, time.Millisecond, time.Millisecond)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := poolA.ExecContext(ctx, `INSERT INTO wire_jobs
			(scope, job_key, scheduled_at, run_at, payload, attempts, lease_generation, lease_owner, lease_until)
			SELECT $1, 'batch-' || i::text, clock_timestamp(), clock_timestamp(), ''::bytea, 1, 1, 'dead-worker', clock_timestamp() - interval '1 second'
			FROM generate_series(1, 101) AS i`, scope); err != nil {
			t.Fatal(err)
		}
		if _, err := oneAttempt.Claim(ctx, "cleanup-worker", time.Minute); !errors.Is(err, sql.ErrNoRows) {
			t.Fatalf("claim after first cleanup batch got %v, want no rows", err)
		}
		var terminalCount int
		if err := poolA.QueryRowContext(ctx, "SELECT count(*) FROM wire_jobs WHERE scope = $1 AND terminal", scope).Scan(&terminalCount); err != nil {
			t.Fatal(err)
		}
		if terminalCount != 100 {
			t.Fatalf("first cleanup batch terminalized %d rows, want 100", terminalCount)
		}
		if _, err := oneAttempt.Claim(ctx, "cleanup-worker", time.Minute); !errors.Is(err, sql.ErrNoRows) {
			t.Fatalf("claim after second cleanup batch got %v, want no rows", err)
		}

		if _, err := poolA.ExecContext(ctx, `INSERT INTO wire_jobs
			(scope, job_key, scheduled_at, run_at, payload, attempts, lease_generation, lease_owner, lease_until)
			VALUES ($1, 'locked', clock_timestamp(), clock_timestamp(), ''::bytea, 1, 1, 'dead-worker', clock_timestamp() - interval '1 second')`, scope); err != nil {
			t.Fatal(err)
		}
		lockTx, err := poolB.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := lockTx.ExecContext(ctx, "UPDATE wire_jobs SET lease_owner = 'lock-holder' WHERE scope = $1 AND job_key = 'locked'", scope); err != nil {
			_ = lockTx.Rollback()
			t.Fatal(err)
		}
		if _, err := oneAttempt.Claim(ctx, "cleanup-worker", time.Minute); !errors.Is(err, sql.ErrNoRows) {
			_ = lockTx.Rollback()
			t.Fatalf("claim with exhausted row locked got %v, want no rows", err)
		}
		if err := lockTx.Rollback(); err != nil {
			t.Fatal(err)
		}
		if _, err := oneAttempt.Claim(ctx, "cleanup-worker", time.Minute); !errors.Is(err, sql.ErrNoRows) {
			t.Fatalf("claim after lock release got %v, want no rows", err)
		}
		if err := poolA.QueryRowContext(ctx, "SELECT count(*) FROM wire_jobs WHERE scope = $1 AND terminal", scope).Scan(&terminalCount); err != nil {
			t.Fatal(err)
		}
		if terminalCount != 102 {
			t.Fatalf("terminalized rows after releasing lock got %d, want 102", terminalCount)
		}
	})

	t.Run("cancellation prevents claim", func(t *testing.T) {
		cancelCtx, stop := context.WithCancel(ctx)
		stop()
		if _, err := qa.Claim(cancelCtx, "worker-a", time.Minute); !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled claim got %v, want context.Canceled", err)
		}
	})
}

func enqueue(ctx context.Context, q *Queue, db *sql.DB, scope, key string, payload []byte, scheduled time.Time) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	if err := q.Enqueue(ctx, tx, scope, key, scheduled, payload); err != nil {
		_ = tx.Rollback()
		return err
	}
	return tx.Commit()
}

func testScope(t *testing.T) string {
	t.Helper()
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		t.Fatal(err)
	}
	return "test-" + hex.EncodeToString(b[:])
}

func cleanupScope(t *testing.T, db *sql.DB, scope string) {
	t.Helper()
	t.Cleanup(func() {
		if _, err := db.ExecContext(context.Background(), "DELETE FROM wire_jobs WHERE scope = $1", scope); err != nil {
			t.Errorf("delete test jobs: %v", err)
		}
	})
}
