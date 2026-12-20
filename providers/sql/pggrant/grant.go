// Package pggrant stores shared application-provisioned grant authority in PostgreSQL.
package pggrant

import (
	"context"
	"database/sql"
	"errors"
	"math"
	"strings"
	"time"

	"github.com/monstercameron/GoWebFrameWire/identity"
)

// ErrConflict reports that the grant authority revision did not match the
// caller's expected revision.
var ErrConflict = errors.New("pggrant: grant revision conflict")

// Schema is the explicit PostgreSQL definition required before using Store.
// Store never applies schema changes during startup.
const Schema = `CREATE TABLE wire_grants (
	tenant text NOT NULL,
	subject text NOT NULL,
	issuer text NOT NULL,
	audience text NOT NULL,
	client_id text NOT NULL,
	grant_id text NOT NULL,
	revision bigint NOT NULL CHECK (revision > 0),
	expires_at timestamptz NOT NULL,
	revoked boolean NOT NULL DEFAULT false,
	PRIMARY KEY (tenant, subject, issuer, audience, client_id)
)`

// Grant is application-provisioned authority for one fully scoped caller.
// It contains identifiers and expiry only; credentials are never persisted.
type Grant struct {
	Tenant    string
	Subject   string
	Issuer    string
	Audience  string
	ClientID  string
	GrantID   string
	ExpiresAt time.Time
}

// Store performs fresh PostgreSQL reads and compare-and-swap grant updates.
// The caller owns the pool and must apply Schema through its migration path.
type Store struct {
	db *sql.DB
}

// New creates a store over a caller-owned PostgreSQL pool.
func New(db *sql.DB) (*Store, error) {
	if db == nil {
		return nil, errors.New("pggrant: database pool is required")
	}
	return &Store{db: db}, nil
}

// Provision atomically installs or swaps a grant when expectedRevision is
// current. The first grant uses revision zero; each successful change advances
// the authority revision exactly once.
func (s *Store) Provision(ctx context.Context, grant Grant, expectedRevision uint64) (uint64, error) {
	if err := validateGrant(grant); err != nil {
		return 0, err
	}
	if ctx == nil {
		return 0, errors.New("pggrant: context is required")
	}
	if s == nil || s.db == nil {
		return 0, errors.New("pggrant: store is unavailable")
	}
	if expectedRevision >= math.MaxInt64 {
		return 0, ErrConflict
	}
	var revision int64
	var err error
	if expectedRevision == 0 {
		err = s.db.QueryRowContext(ctx, `INSERT INTO wire_grants
			(tenant, subject, issuer, audience, client_id, grant_id, revision, expires_at, revoked)
			VALUES ($1, $2, $3, $4, $5, $6, 1, $7, false)
			ON CONFLICT (tenant, subject, issuer, audience, client_id) DO NOTHING
			RETURNING revision`, grant.Tenant, grant.Subject, grant.Issuer, grant.Audience,
			grant.ClientID, grant.GrantID, grant.ExpiresAt).Scan(&revision)
	} else {
		err = s.db.QueryRowContext(ctx, `UPDATE wire_grants
			SET grant_id = $6, revision = revision + 1, expires_at = $7, revoked = false
			WHERE tenant = $1 AND subject = $2 AND issuer = $3 AND audience = $4
				AND client_id = $5 AND revision = $8
			RETURNING revision`, grant.Tenant, grant.Subject, grant.Issuer, grant.Audience,
			grant.ClientID, grant.GrantID, grant.ExpiresAt, expectedRevision).Scan(&revision)
	}
	if errors.Is(err, sql.ErrNoRows) {
		return 0, ErrConflict
	}
	if err != nil {
		return 0, err
	}
	return uint64(revision), nil
}

// Revoke advances the current authority revision and marks its grant revoked.
// A stale or repeated expected revision returns ErrConflict.
func (s *Store) Revoke(ctx context.Context, p identity.Principal, expectedRevision uint64) (uint64, error) {
	if err := validatePrincipal(p); err != nil {
		return 0, err
	}
	if ctx == nil {
		return 0, errors.New("pggrant: context is required")
	}
	if s == nil || s.db == nil {
		return 0, errors.New("pggrant: store is unavailable")
	}
	if expectedRevision == 0 || expectedRevision >= math.MaxInt64 {
		return 0, ErrConflict
	}
	if p.Revision != expectedRevision {
		return 0, ErrConflict
	}
	var revision int64
	err := s.db.QueryRowContext(ctx, `UPDATE wire_grants
		SET revision = revision + 1, revoked = true
		WHERE tenant = $1 AND subject = $2 AND issuer = $3 AND audience = $4
			AND client_id = $5 AND grant_id = $6 AND revision = $7 AND revoked = false
		RETURNING revision`, p.Tenant, p.Subject, p.Issuer, p.Audience, p.ClientID,
		p.GrantID, expectedRevision).Scan(&revision)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, ErrConflict
	}
	if err != nil {
		return 0, err
	}
	return uint64(revision), nil
}

// Revision returns the current live revision for p's complete authority
// binding. A missing, expired, revoked or swapped grant returns zero. Every
// call queries PostgreSQL so delivery guards recover after missed wake-ups.
func (s *Store) Revision(ctx context.Context, p identity.Principal) (uint64, error) {
	if err := validatePrincipal(p); err != nil {
		return 0, err
	}
	if ctx == nil {
		return 0, errors.New("pggrant: context is required")
	}
	if s == nil || s.db == nil {
		return 0, errors.New("pggrant: store is unavailable")
	}
	var revision int64
	err := s.db.QueryRowContext(ctx, liveGrant,
		p.Tenant, p.Subject, p.Issuer, p.Audience, p.ClientID, p.GrantID, p.Revision).Scan(&revision)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	return uint64(revision), nil
}

const liveGrant = `SELECT revision FROM wire_grants
		WHERE tenant = $1 AND subject = $2 AND issuer = $3 AND audience = $4
			AND client_id = $5 AND grant_id = $6 AND revision = $7
			AND revoked = false AND expires_at > clock_timestamp()`

// Lock verifies a current grant and prevents concurrent replacement or
// revocation until the caller ends tx. Acquire after claiming replay but
// before consuming an approval, writing or disclosing any stored result.
// An absent, expired, revoked or stale grant returns ErrConflict.
func Lock(ctx context.Context, tx *sql.Tx, p identity.Principal) error {
	if tx == nil {
		return errors.New("pggrant: transaction is required")
	}
	if err := validatePrincipal(p); err != nil {
		return err
	}
	var revision int64
	err := tx.QueryRowContext(ctx, liveGrant+" FOR SHARE",
		p.Tenant, p.Subject, p.Issuer, p.Audience, p.ClientID, p.GrantID, p.Revision).Scan(&revision)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrConflict
	}
	return err
}

func validateGrant(grant Grant) error {
	values := [...]string{grant.Tenant, grant.Subject, grant.Issuer, grant.Audience, grant.ClientID, grant.GrantID}
	for _, value := range values {
		if value == "" || strings.TrimSpace(value) != value {
			return errors.New("pggrant: grant binding fields must be non-empty and trimmed")
		}
	}
	if grant.ExpiresAt.IsZero() || !time.Now().Before(grant.ExpiresAt) {
		return errors.New("pggrant: grant expiry must be in the future")
	}
	return nil
}

func validatePrincipal(p identity.Principal) error {
	if p.Tenant == "" || p.Subject == "" || p.Issuer == "" || p.Audience == "" || p.ClientID == "" || p.GrantID == "" || p.Revision == 0 || p.Revision > math.MaxInt64 {
		return errors.New("pggrant: principal grant binding is incomplete")
	}
	return nil
}
