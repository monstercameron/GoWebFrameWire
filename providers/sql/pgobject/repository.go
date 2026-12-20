package pgobject

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/monstercameron/GoWebFrameWire/object"
	sqlstore "github.com/monstercameron/GoWebFrameWire/providers/sql"
	"github.com/monstercameron/GoWebFrameWire/providers/sql/postgres"
)

const maxClaimBatch = 1000

// Repository implements object.Repository with a caller-owned PostgreSQL pool.
// It never applies schema changes or closes the pool.
type Repository struct {
	db *sql.DB
}

// New creates a repository over db. Apply Schema, IntentSchema, ObjectSchema
// and ExpiryIndex before the first use.
func New(db *sql.DB) (*Repository, error) {
	if db == nil {
		return nil, errors.New("pgobject: database pool is required")
	}
	return &Repository{db: db}, nil
}

var _ object.Repository = (*Repository)(nil)

// CreateIntent durably reserves the immutable staging key and saves the intent.
func (r *Repository) CreateIntent(ctx context.Context, intent object.Intent) error {
	if err := r.valid(ctx); err != nil {
		return err
	}
	if !validIntent(intent) {
		return object.ErrInvalidArgument
	}
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("pgobject: begin intent creation: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	_, err = tx.ExecContext(ctx, `INSERT INTO wire_object_keys (staging_key, state)
		VALUES ($1, 'pending')`, intent.StagingKey)
	if err != nil {
		return duplicateOrProvider(err)
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO wire_object_intents
		(id, staging_key, audience, tenant, issuer, subject, client_id, grant_id, revision, delegated,
		 resource, size, media_type, expires_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)`,
		intent.ID, intent.StagingKey, intent.Scope.Audience, intent.Scope.Tenant, intent.Scope.Issuer, intent.Scope.Subject,
		intent.Scope.ClientID, intent.Scope.GrantID, intent.Scope.Revision, intent.Scope.Delegated,
		intent.Resource, intent.Size, intent.MediaType, intent.ExpiresAt.UTC().Truncate(time.Microsecond))
	if err != nil {
		return duplicateOrProvider(err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("pgobject: commit intent creation: %w", err)
	}
	return nil
}

// Intent returns the durable intent, including expired or cleanup-claimed rows.
func (r *Repository) Intent(ctx context.Context, id string) (object.Intent, error) {
	if err := r.valid(ctx); err != nil {
		return object.Intent{}, err
	}
	if id == "" {
		return object.Intent{}, object.ErrNotFound
	}
	var intent object.Intent
	err := scanIntent(r.db.QueryRowContext(ctx, `SELECT `+intentColumns+`
		FROM wire_object_intents WHERE id = $1`, id), &intent)
	if errors.Is(err, sql.ErrNoRows) {
		return object.Intent{}, object.ErrNotFound
	}
	if err != nil {
		return object.Intent{}, fmt.Errorf("pgobject: read intent: %w", err)
	}
	return intent, nil
}

// Complete compares all immutable intent metadata and consumes a live,
// unclaimed intent in one transaction. PostgreSQL's clock decides expiry.
func (r *Repository) Complete(ctx context.Context, intentID string, obj object.Object, _ time.Time) error {
	if err := r.valid(ctx); err != nil {
		return err
	}
	if intentID == "" || !validObject(obj) {
		return object.ErrInvalidArgument
	}
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("pgobject: begin completion: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	var intent object.Intent
	var expired, claimed bool
	err = scanIntent(tx.QueryRowContext(ctx, `SELECT `+intentColumns+`, expires_at <= clock_timestamp(), claim_owner <> ''
		FROM wire_object_intents WHERE id = $1 FOR UPDATE`, intentID), &intent, &expired, &claimed)
	if errors.Is(err, sql.ErrNoRows) {
		return object.ErrNotFound
	}
	if err != nil {
		return fmt.Errorf("pgobject: lock intent: %w", err)
	}
	if claimed {
		return object.ErrNotFound
	}
	if expired {
		return object.ErrExpired
	}
	if !matches(intent, obj) {
		return object.ErrVerification
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO wire_objects
		(id, staging_key, audience, tenant, issuer, subject, client_id, grant_id, revision, delegated,
		 resource, version, size, media_type)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)`,
		obj.ID, obj.Key, obj.Scope.Audience, obj.Scope.Tenant, obj.Scope.Issuer, obj.Scope.Subject, obj.Scope.ClientID,
		obj.Scope.GrantID, obj.Scope.Revision, obj.Scope.Delegated, obj.Resource,
		obj.Version, obj.Size, obj.MediaType)
	if err != nil {
		return duplicateOrProvider(err)
	}
	res, err := tx.ExecContext(ctx, `UPDATE wire_object_keys SET state = 'completed' WHERE staging_key = $1 AND state = 'pending'`, intent.StagingKey)
	if err != nil {
		return fmt.Errorf("pgobject: complete staging key: %w", err)
	}
	if count, err := res.RowsAffected(); err != nil || count != 1 {
		if err != nil {
			return fmt.Errorf("pgobject: confirm staging key: %w", err)
		}
		return object.ErrNotFound
	}
	// The row lock or unique-index insert can block past the expiry time.
	res, err = tx.ExecContext(ctx, `DELETE FROM wire_object_intents
WHERE id=$1 AND expires_at > clock_timestamp() AND claim_owner=''`, intentID)
	if err != nil {
		return fmt.Errorf("pgobject: consume intent: %w", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("pgobject: verify consumption: %w", err)
	}
	if n != 1 {
		return object.ErrExpired
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("pgobject: commit completion: %w", err)
	}
	return nil
}

// Object returns immutable verified metadata by object ID.
func (r *Repository) Object(ctx context.Context, id string) (object.Object, error) {
	if err := r.valid(ctx); err != nil {
		return object.Object{}, err
	}
	if id == "" {
		return object.Object{}, object.ErrNotFound
	}
	var obj object.Object
	err := r.db.QueryRowContext(ctx, `SELECT id, audience, tenant, issuer, subject, client_id, grant_id,
		revision, delegated, resource, staging_key, version, size, media_type
		FROM wire_objects WHERE id = $1`, id).Scan(&obj.ID, &obj.Scope.Audience, &obj.Scope.Tenant,
		&obj.Scope.Issuer, &obj.Scope.Subject, &obj.Scope.ClientID, &obj.Scope.GrantID, &obj.Scope.Revision,
		&obj.Scope.Delegated, &obj.Resource, &obj.Key, &obj.Version, &obj.Size, &obj.MediaType)
	if errors.Is(err, sql.ErrNoRows) {
		return object.Object{}, object.ErrNotFound
	}
	if err != nil {
		return object.Object{}, fmt.Errorf("pgobject: read object: %w", err)
	}
	return obj, nil
}

// ClaimExpired leases a bounded batch of expired intents. Row locks and the
// owner plus live lease fence prevent concurrent cleanup and completion.
func (r *Repository) ClaimExpired(ctx context.Context, _ time.Time, limit int, owner string, leaseUntil time.Time) ([]object.Intent, error) {
	if err := r.valid(ctx); err != nil {
		return nil, err
	}
	if limit < 1 || limit > maxClaimBatch || !validText(owner, 256) || leaseUntil.IsZero() {
		return nil, object.ErrInvalidArgument
	}
	var liveLease bool
	if err := r.db.QueryRowContext(ctx, `SELECT $1::timestamptz > clock_timestamp()`, leaseUntil).Scan(&liveLease); err != nil {
		return nil, fmt.Errorf("pgobject: validate cleanup lease: %w", err)
	}
	if !liveLease {
		return nil, object.ErrInvalidArgument
	}
	rows, err := r.db.QueryContext(ctx, `WITH candidates AS MATERIALIZED (
		SELECT id FROM wire_object_intents
		WHERE expires_at <= clock_timestamp()
			AND (claim_until IS NULL OR claim_until <= clock_timestamp())
		ORDER BY expires_at, id
		LIMIT $1 FOR UPDATE SKIP LOCKED
		)
		UPDATE wire_object_intents AS i SET claim_owner = $2, claim_until = $3
		FROM candidates AS c WHERE i.id = c.id AND $3 > clock_timestamp()
		RETURNING `+returnedIntentColumns,
		limit, owner, leaseUntil.UTC().Truncate(time.Microsecond))
	if err != nil {
		return nil, fmt.Errorf("pgobject: claim expired intents: %w", err)
	}
	defer func() { _ = rows.Close() }()
	items := make([]object.Intent, 0, limit)
	for rows.Next() {
		var intent object.Intent
		if err := scanIntent(rows, &intent); err != nil {
			return nil, fmt.Errorf("pgobject: scan claimed intent: %w", err)
		}
		items = append(items, intent)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("pgobject: iterate claimed intents: %w", err)
	}
	return items, nil
}

// DeleteClaimedIntent removes an expired intent only while owner still holds
// its live lease. The key reservation remains permanently unavailable.
func (r *Repository) DeleteClaimedIntent(ctx context.Context, id, owner string) error {
	return r.finishClaim(ctx, id, owner, `DELETE FROM wire_object_intents
		WHERE id = $1 AND claim_owner = $2 AND claim_until > clock_timestamp()`, true)
}

// ReleaseExpiredClaim clears a claim only when owner still holds its lease.
func (r *Repository) ReleaseExpiredClaim(ctx context.Context, id, owner string) error {
	return r.finishClaim(ctx, id, owner, `UPDATE wire_object_intents
		SET claim_owner = '', claim_until = NULL
		WHERE id = $1 AND claim_owner = $2 AND claim_until > clock_timestamp()`, false)
}

func (r *Repository) finishClaim(ctx context.Context, id, owner, query string, deleting bool) error {
	if err := r.valid(ctx); err != nil {
		return err
	}
	if id == "" || !validText(owner, 256) {
		return object.ErrInvalidArgument
	}
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("pgobject: begin cleanup claim: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	if deleting {
		var key string
		err := tx.QueryRowContext(ctx, `SELECT staging_key FROM wire_object_intents
			WHERE id = $1 AND claim_owner = $2 AND claim_until > clock_timestamp() FOR UPDATE`, id, owner).Scan(&key)
		if errors.Is(err, sql.ErrNoRows) {
			return object.ErrNotFound
		}
		if err != nil {
			return fmt.Errorf("pgobject: lock cleanup intent: %w", err)
		}
		if _, err := tx.ExecContext(ctx, `UPDATE wire_object_keys SET state = 'deleted'
			WHERE staging_key = $1 AND state = 'pending'`, key); err != nil {
			return fmt.Errorf("pgobject: mark deleted staging key: %w", err)
		}
	}
	res, err := tx.ExecContext(ctx, query, id, owner)
	if err != nil {
		return fmt.Errorf("pgobject: finish cleanup claim: %w", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("pgobject: confirm cleanup claim: %w", err)
	}
	if n != 1 {
		return object.ErrNotFound
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("pgobject: commit cleanup claim: %w", err)
	}
	return nil
}

const intentColumns = `id, staging_key, audience, tenant, issuer, subject, client_id, grant_id, revision,
	delegated, resource, size, media_type, expires_at`

const returnedIntentColumns = `i.id, i.staging_key, i.audience, i.tenant, i.issuer, i.subject, i.client_id,
	i.grant_id, i.revision, i.delegated, i.resource, i.size, i.media_type, i.expires_at`

type rowScanner interface {
	Scan(dest ...any) error
}

func scanIntent(row rowScanner, intent *object.Intent, extra ...any) error {
	dest := []any{&intent.ID, &intent.StagingKey, &intent.Scope.Audience, &intent.Scope.Tenant, &intent.Scope.Issuer,
		&intent.Scope.Subject, &intent.Scope.ClientID, &intent.Scope.GrantID, &intent.Scope.Revision,
		&intent.Scope.Delegated, &intent.Resource, &intent.Size, &intent.MediaType, &intent.ExpiresAt}
	dest = append(dest, extra...)
	if err := row.Scan(dest...); err != nil {
		return err
	}
	intent.ExpiresAt = intent.ExpiresAt.UTC()
	return nil
}

func (r *Repository) valid(ctx context.Context) error {
	if ctx == nil {
		return object.ErrInvalidArgument
	}
	if r == nil || r.db == nil {
		return object.ErrProvider
	}
	return nil
}

func validIntent(intent object.Intent) bool {
	return validText(intent.ID, 512) && validText(intent.StagingKey, 2048) && validScope(intent.Scope) &&
		validText(intent.Resource, 2048) && intent.Size > 0 && validText(intent.MediaType, 256) && !intent.ExpiresAt.IsZero()
}

func validObject(obj object.Object) bool {
	return validText(obj.ID, 512) && validScope(obj.Scope) && validText(obj.Resource, 2048) &&
		validText(obj.Key, 2048) && validText(obj.Version, 2048) && obj.Size > 0 && validText(obj.MediaType, 256)
}

func validScope(scope object.Scope) bool {
	if !validText(scope.Audience, 512) || !validText(scope.Tenant, 512) || !validText(scope.Subject, 512) || scope.Revision > math.MaxInt64 {
		return false
	}
	for _, field := range []string{scope.Issuer, scope.ClientID, scope.GrantID} {
		if (scope.Delegated || field != "") && !validText(field, 512) {
			return false
		}
	}
	return !scope.Delegated || scope.Revision > 0
}

func validText(value string, max int) bool {
	return value != "" && len(value) <= max && strings.TrimSpace(value) == value
}

func matches(intent object.Intent, obj object.Object) bool {
	return intent.Scope == obj.Scope && intent.Resource == obj.Resource && intent.StagingKey == obj.Key &&
		intent.Size == obj.Size && intent.MediaType == obj.MediaType
}

func duplicateOrProvider(err error) error {
	if errors.Is(postgres.Classify(err), sqlstore.ErrDuplicate) {
		return errors.Join(object.ErrInvalidArgument, err)
	}
	return fmt.Errorf("pgobject: write object metadata: %w", err)
}
