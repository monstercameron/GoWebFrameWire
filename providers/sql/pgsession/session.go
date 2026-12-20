// Package pgsession stores Werks server sessions in PostgreSQL.
package pgsession

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"github.com/monstercameron/GoWebFrameWerks/auth"
)

const (
	// MaxUserPayloadBytes bounds the serialized user projection held per session.
	MaxUserPayloadBytes  = 16 << 10
	maxDeploymentIDBytes = 128
)

// Schema is the explicit PostgreSQL definition required before using Store.
// It creates one table and contains no implicit migration behavior.
const Schema = `CREATE TABLE wire_sessions (
	deployment_id text NOT NULL,
	session_hash bytea NOT NULL,
	user_payload bytea NOT NULL,
	expires_at timestamptz NOT NULL,
	revoked boolean NOT NULL DEFAULT false,
	PRIMARY KEY (deployment_id, session_hash),
	CHECK (octet_length(user_payload) <= 16384)
)`

// Store implements auth.SessionStore using a caller-owned PostgreSQL pool.
// The pool is never closed by Store. Its deployment ID separates independent
// applications sharing the same table.
type Store[U any] struct {
	db           *sql.DB
	deploymentID string
}

// New constructs a store over an existing pool. The caller must apply Schema
// through its migration process before using the returned store.
func New[U any](db *sql.DB, deploymentID string) (*Store[U], error) {
	if db == nil {
		return nil, errors.New("pgsession: database pool is required")
	}
	if deploymentID == "" || len(deploymentID) > maxDeploymentIDBytes || strings.TrimSpace(deploymentID) != deploymentID {
		return nil, errors.New("pgsession: deployment identifier must be 1 to 128 non-space bytes")
	}
	return &Store[U]{db: db, deploymentID: deploymentID}, nil
}

var _ auth.SessionStore[struct{}] = (*Store[struct{}])(nil)

// Get returns the unrevoked, unexpired session for id. Session IDs are hashed
// before querying so neither cookies nor bearer credentials become DB keys.
func (s *Store[U]) Get(ctx context.Context, id string) (auth.Session[U], bool, error) {
	var zero auth.Session[U]
	if ctx == nil {
		return zero, false, errors.New("pgsession: context is required")
	}
	if s == nil || s.db == nil {
		return zero, false, errors.New("pgsession: store is unavailable")
	}
	if id == "" {
		return zero, false, nil
	}
	var payload []byte
	var expiresAt time.Time
	err := s.db.QueryRowContext(ctx, `SELECT user_payload, expires_at
		FROM wire_sessions
		WHERE deployment_id = $1 AND session_hash = $2 AND revoked = false AND expires_at > now()`,
		s.deploymentID, sessionHash(id)).Scan(&payload, &expiresAt)
	if errors.Is(err, sql.ErrNoRows) {
		return zero, false, nil
	}
	if err != nil {
		return zero, false, err
	}
	if len(payload) > MaxUserPayloadBytes {
		return zero, false, errors.New("pgsession: stored user payload exceeds limit")
	}
	var user U
	if err := json.Unmarshal(payload, &user); err != nil {
		return zero, false, errors.New("pgsession: stored user payload is invalid")
	}
	return auth.Session[U]{ID: id, User: user, ExpiresAt: expiresAt}, true, nil
}

// Put stores a bounded user projection until the explicit future expiry. A
// live ID cannot be rebound to a different user or expiry. Rotate to a
// fresh, unpredictable ID when the user, grant or expiration changes.
func (s *Store[U]) Put(ctx context.Context, sess auth.Session[U]) error {
	if ctx == nil {
		return errors.New("pgsession: context is required")
	}
	if s == nil || s.db == nil {
		return errors.New("pgsession: store is unavailable")
	}
	if sess.ID == "" {
		return auth.ErrInvalidSessionID
	}
	if sess.ExpiresAt.IsZero() || !time.Now().Before(sess.ExpiresAt) {
		return errors.New("pgsession: session expiry must be in the future")
	}
	payload, err := json.Marshal(sess.User)
	if err != nil {
		return errors.New("pgsession: user projection cannot be encoded")
	}
	if len(payload) > MaxUserPayloadBytes {
		return errors.New("pgsession: user projection exceeds 16384 bytes")
	}
	result, err := s.db.ExecContext(ctx, `INSERT INTO wire_sessions
		(deployment_id, session_hash, user_payload, expires_at, revoked)
		VALUES ($1, $2, $3, $4, false)
		ON CONFLICT (deployment_id, session_hash) DO UPDATE
		SET user_payload = EXCLUDED.user_payload, expires_at = EXCLUDED.expires_at, revoked = false
		WHERE wire_sessions.expires_at <= now() OR
			(NOT wire_sessions.revoked AND wire_sessions.user_payload = EXCLUDED.user_payload
			 AND wire_sessions.expires_at = EXCLUDED.expires_at)`,
		s.deploymentID, sessionHash(sess.ID), payload, sess.ExpiresAt)
	if err != nil {
		return err
	}
	rows, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if rows == 0 {
		return auth.ErrSessionRevoked
	}
	return nil
}

// Delete irreversibly revokes the stored session until its expiry. Repeated
// revocation and revocation of an absent ID are successful no-ops.
func (s *Store[U]) Delete(ctx context.Context, id string) error {
	if ctx == nil {
		return errors.New("pgsession: context is required")
	}
	if s == nil || s.db == nil {
		return errors.New("pgsession: store is unavailable")
	}
	if id == "" {
		return nil
	}
	_, err := s.db.ExecContext(ctx, `UPDATE wire_sessions SET revoked = true
		WHERE deployment_id = $1 AND session_hash = $2 AND expires_at > now()`,
		s.deploymentID, sessionHash(id))
	return err
}

// Prune deletes at most limit expired rows for this deployment. Schedule
// calls outside request handling. An active or revoked but unexpired row is
// never selected for cleanup.
func (s *Store[U]) Prune(ctx context.Context, limit int) (int64, error) {
	if s == nil || s.db == nil || ctx == nil || limit < 1 || limit > 1000 {
		return 0, errors.New("pgsession: invalid cleanup request")
	}
	result, err := s.db.ExecContext(ctx, `WITH expired AS MATERIALIZED (
			SELECT deployment_id, session_hash FROM wire_sessions
			WHERE deployment_id = $1 AND expires_at <= now()
			ORDER BY expires_at, session_hash LIMIT $2 FOR UPDATE SKIP LOCKED
		)
		DELETE FROM wire_sessions AS s USING expired AS e
		WHERE s.deployment_id = e.deployment_id AND s.session_hash = e.session_hash`, s.deploymentID, limit)
	if err != nil {
		return 0, err
	}
	return result.RowsAffected()
}

func sessionHash(id string) []byte {
	hash := sha256.Sum256([]byte(id))
	return hash[:]
}
