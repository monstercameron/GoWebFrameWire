// Package pgreplay adapts a caller-owned PostgreSQL transaction to rpc.ReplayStore.
// Use READ COMMITTED transactions. The application owns the transaction, pool,
// schema installation and commit.
package pgreplay

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/monstercameron/GoWebFrameWerks/rpc"
)

// Schema creates the replay ledger. Install it as an explicit migration.
const Schema = `CREATE TABLE wire_replay (
	key_digest bytea PRIMARY KEY CHECK (octet_length(key_digest) = 32),
	request_digest bytea NOT NULL CHECK (octet_length(request_digest) = 32),
	expires_at timestamptz NOT NULL,
	complete boolean NOT NULL DEFAULT false,
	claim_id text NOT NULL,
	result_version bigint,
	result_status integer,
	result_code text,
	public_bytes bytea,
	grant_digest bytea,
	approval_digest bytea,
	CHECK (NOT complete OR (
		result_version IS NOT NULL AND result_status BETWEEN 100 AND 599 AND
		result_code IS NOT NULL AND public_bytes IS NOT NULL AND
		octet_length(public_bytes) <= 1048576 AND
		grant_digest IS NOT NULL AND octet_length(grant_digest) = 32 AND
		approval_digest IS NOT NULL AND octet_length(approval_digest) = 32
	))
);`

// MaxPublicBytes bounds the serialized result stored by one replay operation.
const MaxPublicBytes = 1 << 20

// MaxRetention bounds how long a committed result can remain replayable.
const MaxRetention = 30 * 24 * time.Hour

var (
	errInvalidClaim  = errors.New("pgreplay: invalid claim scope or expiry")
	errInvalidResult = errors.New("pgreplay: invalid replay result")
)

// Store implements rpc.ReplayStore within tx. The transaction is borrowed and
// remains owned by the caller; Store never commits, rolls back or closes it.
type Store struct {
	tx *sql.Tx
}

// New returns a replay store bound to the caller's open transaction.
func New(tx *sql.Tx) *Store { return &Store{tx: tx} }

var _ rpc.ReplayStore = (*Store)(nil)

// Claim atomically inserts or inspects a scoped operation row in the caller's
// transaction. Only the digest of ReplayKey is persisted, never its fields.
func (s *Store) Claim(ctx context.Context, key rpc.ReplayKey, digest [32]byte, expires time.Time) (rpc.ReplayOutcome, error) {
	if s == nil || s.tx == nil {
		return rpc.ReplayOutcome{}, errors.New("pgreplay: transaction is required")
	}
	now := time.Now()
	if key.Application == "" || key.Tenant == "" || key.Issuer == "" || key.Subject == "" || key.Method == "" || key.OperationID == "" || !expires.After(now) || expires.After(now.Add(MaxRetention)) {
		return rpc.ReplayOutcome{}, errInvalidClaim
	}
	id := key.Digest()
	token := rand.Text()
	var acquired bool
	err := s.tx.QueryRowContext(ctx, `
		INSERT INTO wire_replay (key_digest, request_digest, expires_at, claim_id)
		VALUES ($1, $2, $3, $4)
		ON CONFLICT (key_digest) DO UPDATE SET
			claim_id = EXCLUDED.claim_id,
			request_digest = EXCLUDED.request_digest,
			expires_at = EXCLUDED.expires_at,
			complete = false,
			result_version = NULL,
			result_status = NULL,
			result_code = NULL,
			public_bytes = NULL,
			grant_digest = NULL,
			approval_digest = NULL
		WHERE wire_replay.expires_at <= clock_timestamp()
		RETURNING true`, id[:], digest[:], expires, token).Scan(&acquired)
	if err == nil && acquired {
		return rpc.ReplayOutcome{State: rpc.ReplayAcquired, Claim: &claim{tx: s.tx, keyDigest: id, requestDigest: digest, token: token}}, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return rpc.ReplayOutcome{}, fmt.Errorf("pgreplay: claim operation: %w", err)
	}

	var storedDigest []byte
	var complete bool
	err = s.tx.QueryRowContext(ctx, `
		SELECT request_digest, expires_at, complete
		FROM wire_replay WHERE key_digest = $1`, id[:]).Scan(&storedDigest, &expires, &complete)
	if err != nil {
		return rpc.ReplayOutcome{}, fmt.Errorf("pgreplay: read operation: %w", err)
	}
	if len(storedDigest) != len(digest) {
		return rpc.ReplayOutcome{}, errors.New("pgreplay: stored digest has invalid size")
	}
	if !equalDigest(storedDigest, digest[:]) {
		return rpc.ReplayOutcome{State: rpc.ReplayConflict}, nil
	}
	if !complete {
		return rpc.ReplayOutcome{State: rpc.ReplayInFlight}, nil
	}
	var result rpc.ReplayResult
	var grantDigest, approvalDigest []byte
	err = s.tx.QueryRowContext(ctx, `
		SELECT result_version, result_status, result_code, public_bytes,
		       grant_digest, approval_digest
		FROM wire_replay WHERE key_digest = $1`, id[:]).Scan(
		&result.Version, &result.Status, &result.Code, &result.PublicBytes, &grantDigest, &approvalDigest)
	if err != nil {
		return rpc.ReplayOutcome{}, fmt.Errorf("pgreplay: read result: %w", err)
	}
	if len(grantDigest) != len(result.GrantDigest) || len(approvalDigest) != len(result.ApprovalDigest) {
		return rpc.ReplayOutcome{}, errors.New("pgreplay: stored authorization digest has invalid size")
	}
	copy(result.GrantDigest[:], grantDigest)
	copy(result.ApprovalDigest[:], approvalDigest)
	result.ExpiresAt = expires
	return rpc.ReplayOutcome{State: rpc.ReplayReplayed, Result: &result}, nil
}

type claim struct {
	tx            *sql.Tx
	keyDigest     [32]byte
	requestDigest [32]byte
	token         string
	done          bool
}

func (c *claim) Complete(ctx context.Context, result rpc.ReplayResult) error {
	if c.done {
		return nil
	}
	if result.Version == 0 || len(result.PublicBytes) > MaxPublicBytes || len(result.Code) > 128 ||
		(result.Status < 200 || result.Status >= 300 && result.Status < 400 || result.Status >= 500) ||
		(!result.ExpiresAt.IsZero() && !time.Now().Before(result.ExpiresAt)) ||
		result.ExpiresAt.After(time.Now().Add(MaxRetention)) {
		return errInvalidResult
	}
	if result.ExpiresAt.IsZero() {
		result.ExpiresAt = time.Now().Add(MaxRetention)
	}
	if result.PublicBytes == nil {
		result.PublicBytes = []byte{}
	}
	res, err := c.tx.ExecContext(ctx, `
		UPDATE wire_replay SET expires_at = $1, complete = true,
			result_version = $2, result_status = $3, result_code = $4,
			public_bytes = $5, grant_digest = $6, approval_digest = $7
		WHERE key_digest = $8 AND request_digest = $9 AND complete = false AND claim_id = $10 AND expires_at > clock_timestamp() AND $1 > clock_timestamp()`,
		result.ExpiresAt, result.Version, result.Status, result.Code, result.PublicBytes,
		result.GrantDigest[:], result.ApprovalDigest[:], c.keyDigest[:], c.requestDigest[:], c.token)
	if err != nil {
		return fmt.Errorf("pgreplay: complete operation: %w", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("pgreplay: confirm completion: %w", err)
	}
	if n != 1 {
		return rpc.ErrReplayClaimLost
	}
	return nil
}

// Commit marks the claim handle complete; the application transaction is the
// only commit boundary and must be committed by its owner.
func (c *claim) Commit(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if c.done {
		return nil
	}
	var complete bool
	if err := c.tx.QueryRowContext(ctx, `SELECT complete FROM wire_replay WHERE key_digest = $1 AND request_digest = $2 AND claim_id = $3`, c.keyDigest[:], c.requestDigest[:], c.token).Scan(&complete); err != nil {
		return fmt.Errorf("pgreplay: verify completion: %w", err)
	}
	if !complete {
		return rpc.ErrReplayNotCompleted
	}
	c.done = true
	return nil
}

// Rollback removes this transaction's claim, including a staged result, from
// the borrowed transaction. The caller decides whether to roll back the rest.
func (c *claim) Rollback(ctx context.Context) error {
	if c.done {
		return nil
	}
	_, err := c.tx.ExecContext(ctx, `DELETE FROM wire_replay WHERE key_digest = $1 AND request_digest = $2 AND claim_id = $3`, c.keyDigest[:], c.requestDigest[:], c.token)
	if err != nil {
		return fmt.Errorf("pgreplay: release operation claim: %w", err)
	}
	c.done = true
	return nil
}

func equalDigest(a, b []byte) bool {
	if len(a) != len(b) {
		return false
	}
	return subtle.ConstantTimeCompare(a, b) == 1
}
