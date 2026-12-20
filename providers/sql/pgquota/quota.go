// Package pgquota stores shared fixed-window quotas in PostgreSQL.
package pgquota

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/binary"
	"errors"
	"math"
	"strings"
	"time"
)

const (
	maxNamespaceBytes = 128
	maxKeyBytes       = 4096
	cleanupBatch      = 32
)

// Schema is the explicit PostgreSQL table definition required before using
// Quota. It has no startup migration behavior.
const Schema = `CREATE TABLE wire_quotas (
	key_hash bytea PRIMARY KEY,
	window_start timestamptz NOT NULL,
	count integer NOT NULL CHECK (count > 0),
	expires_at timestamptz NOT NULL
)`

// ExpiryIndex supports ordered cleanup of expired counters.
const ExpiryIndex = `CREATE INDEX wire_quotas_expiry ON wire_quotas (expires_at)`

// Quota atomically debits a PostgreSQL fixed-window quota. The caller owns db;
// every process using the same namespace and keys must use identical limits.
type Quota struct {
	db        *sql.DB
	namespace string
	limit     int
	window    time.Duration
}

// New creates a quota provider over a caller-owned PostgreSQL pool. Schema
// must be applied explicitly through the deployment's migration process.
func New(db *sql.DB, namespace string, limit int, window time.Duration) (*Quota, error) {
	if db == nil {
		return nil, errors.New("pgquota: database pool is required")
	}
	if namespace == "" || len(namespace) > maxNamespaceBytes || strings.TrimSpace(namespace) != namespace {
		return nil, errors.New("pgquota: namespace must be 1 to 128 non-space bytes")
	}
	if limit <= 0 || limit > math.MaxInt32 {
		return nil, errors.New("pgquota: limit must be a positive 32-bit integer")
	}
	if window < time.Microsecond || window > 365*24*time.Hour || window%time.Microsecond != 0 {
		return nil, errors.New("pgquota: window must be whole microseconds between one microsecond and one year")
	}
	return &Quota{db: db, namespace: namespace, limit: limit, window: window}, nil
}

var _ interface {
	Allow(context.Context, string) (bool, time.Duration, error)
} = (*Quota)(nil)

const allowQuery = `WITH clock AS (
	SELECT clock_timestamp() AS now
), bounds AS (
	SELECT now,
		date_bin($2::double precision * interval '1 second', now, timestamptz 'epoch') AS window_start
	FROM clock
), debit AS (
	INSERT INTO wire_quotas (key_hash, window_start, count, expires_at)
	SELECT $1, window_start, 1, window_start + ($2::double precision * interval '1 second')
	FROM bounds
	ON CONFLICT (key_hash) DO UPDATE SET
		window_start = EXCLUDED.window_start,
		count = CASE WHEN wire_quotas.window_start = EXCLUDED.window_start THEN wire_quotas.count + 1 ELSE 1 END,
		expires_at = EXCLUDED.expires_at
	WHERE wire_quotas.window_start < EXCLUDED.window_start OR
		(wire_quotas.window_start = EXCLUDED.window_start AND wire_quotas.count < $3)
	RETURNING 1
), cleanup_candidates AS (
	SELECT q.key_hash
	FROM wire_quotas AS q, bounds
	WHERE q.expires_at <= bounds.now AND q.key_hash <> $1
	ORDER BY q.expires_at
	LIMIT $4
	FOR UPDATE OF q SKIP LOCKED
), cleanup AS (
	DELETE FROM wire_quotas AS q USING cleanup_candidates AS c
	WHERE q.key_hash = c.key_hash
	RETURNING 1
)
SELECT EXISTS (SELECT 1 FROM debit),
	CASE WHEN EXISTS (SELECT 1 FROM debit) THEN 0::double precision
	ELSE greatest(0, extract(epoch FROM (bounds.window_start + ($2::double precision * interval '1 second') - bounds.now)))::double precision END,
	(SELECT count(*) FROM cleanup)
FROM bounds`

// Allow atomically consumes one unit when key has capacity in the current
// database-clock window. Denials return the same remaining-window delay to all
// callers, rounded only when Wire forms the HTTP Retry-After header.
func (q *Quota) Allow(ctx context.Context, key string) (bool, time.Duration, error) {
	if ctx == nil {
		return false, 0, errors.New("pgquota: context is required")
	}
	if q == nil || q.db == nil {
		return false, 0, errors.New("pgquota: provider is unavailable")
	}
	if key == "" || len(key) > maxKeyBytes {
		return false, 0, errors.New("pgquota: key must be 1 to 4096 bytes")
	}
	var allowed bool
	var retrySeconds float64
	var cleanupCount int
	windowSeconds := q.window.Seconds()
	err := q.db.QueryRowContext(ctx, allowQuery, quotaKeyHash(q.namespace, key), windowSeconds, q.limit, cleanupBatch).Scan(&allowed, &retrySeconds, &cleanupCount)
	if err != nil {
		return false, 0, err
	}
	if retrySeconds < 0 || math.IsNaN(retrySeconds) || math.IsInf(retrySeconds, 0) || retrySeconds > math.MaxInt64/float64(time.Second) {
		return false, 0, errors.New("pgquota: database returned an invalid retry delay")
	}
	return allowed, time.Duration(math.Ceil(retrySeconds * float64(time.Second))), nil
}

func quotaKeyHash(namespace, key string) []byte {
	data := make([]byte, 0, 16+len(namespace)+len(key))
	var size [8]byte
	binary.BigEndian.PutUint64(size[:], uint64(len(namespace)))
	data = append(data, size[:]...)
	data = append(data, namespace...)
	binary.BigEndian.PutUint64(size[:], uint64(len(key)))
	data = append(data, size[:]...)
	data = append(data, key...)
	hash := sha256.Sum256(data)
	return hash[:]
}
