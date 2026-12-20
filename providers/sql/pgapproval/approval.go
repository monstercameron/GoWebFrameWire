// Package pgapproval stores delegated action approvals in PostgreSQL.
//
// The package never creates its table implicitly. Apply Schema explicitly
// during deployment before constructing Store.
package pgapproval

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/monstercameron/GoWebFrameWerks/rpc"
)

// MaxInputBytes bounds the canonical reviewed input stored per approval.
const MaxInputBytes = 64 << 10

// Schema creates the table used by Store. Applications apply it explicitly.
const Schema = `CREATE TABLE wire_approvals (
	id text PRIMARY KEY,
	app text NOT NULL,
	tenant text NOT NULL,
	issuer text NOT NULL,
	subject text NOT NULL,
	client text NOT NULL,
	delegation text NOT NULL,
	method text NOT NULL,
	operation_id text NOT NULL,
	grant_id text NOT NULL,
	principal_revision bigint NOT NULL CHECK (principal_revision > 0),
	digest bytea NOT NULL CHECK (octet_length(digest) = 32),
	expires_at timestamptz NOT NULL,
	state text NOT NULL CHECK (state IN ('pending', 'approved', 'cancelled', 'consumed')),
	input bytea NOT NULL CHECK (octet_length(input) BETWEEN 1 AND 65536),
	operation_digest bytea NOT NULL UNIQUE CHECK (octet_length(operation_digest) = 32)
)`

// ErrNotFound means the approval is absent, stale, expired or in an unsafe state.
var ErrNotFound = errors.New("pgapproval: approval not found or no longer valid")

// Approval is the immutable trusted binding required to change an approval.
type Approval struct {
	ID        string
	Key       rpc.ReplayKey
	GrantID   string
	Revision  uint64
	Digest    [32]byte
	ExpiresAt time.Time
}

// Store writes approvals using the supplied database pool. The caller owns db.
type Store struct {
	db *sql.DB
}

// New returns a store that uses db without taking ownership of it.
func New(db *sql.DB) (*Store, error) {
	if db == nil {
		return nil, errors.New("pgapproval: nil database")
	}
	return &Store{db: db}, nil
}

// Prepare records the exact reviewed input as a pending approval.
func (s *Store) Prepare(ctx context.Context, approval Approval, input []byte) error {
	if err := validate(approval); err != nil {
		return err
	}
	if len(input) == 0 || len(input) > MaxInputBytes || rpc.ReplayDigest(input) != approval.Digest {
		return errors.New("pgapproval: invalid reviewed input or digest")
	}
	operation := approval.Key.Digest()
	result, err := s.db.ExecContext(ctx, `INSERT INTO wire_approvals
		(id, app, tenant, issuer, subject, client, delegation, method, operation_id,
		 grant_id, principal_revision, digest, expires_at, state, input, operation_digest)
		SELECT $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, 'pending', $14, $15
		WHERE $13 > clock_timestamp()`,
		approval.ID, approval.Key.Application, approval.Key.Tenant, approval.Key.Issuer,
		approval.Key.Subject, approval.Key.Client, approval.Key.Delegation,
		approval.Key.Method, approval.Key.OperationID, approval.GrantID,
		int64(approval.Revision), approval.Digest[:], canonicalExpiry(approval.ExpiresAt), input, operation[:])
	if err != nil {
		return fmt.Errorf("pgapproval: prepare approval: %w", err)
	}
	n, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("pgapproval: prepare approval: %w", err)
	}
	if n != 1 {
		return ErrNotFound
	}
	return nil
}

// Pending returns the reviewed input only while the same approval is pending
// and unexpired according to the PostgreSQL server clock.
func (s *Store) Pending(ctx context.Context, id string) (Approval, []byte, error) {
	var approval Approval
	var input []byte
	var digest []byte
	err := s.db.QueryRowContext(ctx, `SELECT id, app, tenant, issuer, subject, client,
		delegation, method, operation_id, grant_id, principal_revision, digest,
		expires_at, input FROM wire_approvals
		WHERE id = $1 AND state = 'pending' AND expires_at > clock_timestamp()`, id).Scan(
		&approval.ID, &approval.Key.Application, &approval.Key.Tenant,
		&approval.Key.Issuer, &approval.Key.Subject, &approval.Key.Client,
		&approval.Key.Delegation, &approval.Key.Method, &approval.Key.OperationID,
		&approval.GrantID, &approval.Revision, &digest, &approval.ExpiresAt, &input)
	if errors.Is(err, sql.ErrNoRows) {
		return Approval{}, nil, ErrNotFound
	}
	if err != nil {
		return Approval{}, nil, fmt.Errorf("pgapproval: read pending approval: %w", err)
	}
	if len(digest) != len(approval.Digest) {
		return Approval{}, nil, errors.New("pgapproval: stored digest has invalid length")
	}
	copy(approval.Digest[:], digest)
	if err := validate(approval); err != nil || rpc.ReplayDigest(input) != approval.Digest {
		return Approval{}, nil, errors.New("pgapproval: invalid stored approval")
	}
	return approval, input, nil
}

// Confirm changes the exact unexpired pending binding to approved.
func (s *Store) Confirm(ctx context.Context, approval Approval) error {
	return s.transition(ctx, nil, approval, `state = 'pending' AND expires_at > clock_timestamp()`, "approved")
}

// Cancel invalidates the exact pending or approved binding.
func (s *Store) Cancel(ctx context.Context, approval Approval) error {
	return s.transition(ctx, nil, approval,
		`state IN ('pending', 'approved') AND expires_at > clock_timestamp()`, "cancelled")
}

// Consume atomically consumes the exact approved binding in the caller's
// transaction. Rolling that transaction back makes the approval usable again.
func (s *Store) Consume(ctx context.Context, tx *sql.Tx, approval Approval) error {
	if tx == nil {
		return errors.New("pgapproval: nil transaction")
	}
	return s.transition(ctx, tx, approval, `state = 'approved' AND expires_at > clock_timestamp()`, "consumed")
}

func (s *Store) transition(ctx context.Context, tx *sql.Tx, approval Approval, state, next string) error {
	if err := validate(approval); err != nil {
		return err
	}
	query := `UPDATE wire_approvals SET state = $14 WHERE id = $1 AND app = $2
		AND tenant = $3 AND issuer = $4 AND subject = $5 AND client = $6
		AND delegation = $7 AND method = $8 AND operation_id = $9
		AND grant_id = $10 AND principal_revision = $11 AND digest = $12
		AND expires_at = $13 AND ` + state
	args := []any{
		approval.ID, approval.Key.Application, approval.Key.Tenant, approval.Key.Issuer,
		approval.Key.Subject, approval.Key.Client, approval.Key.Delegation,
		approval.Key.Method, approval.Key.OperationID, approval.GrantID,
		int64(approval.Revision), approval.Digest[:], canonicalExpiry(approval.ExpiresAt), next,
	}
	var result sql.Result
	var err error
	if tx == nil {
		result, err = s.db.ExecContext(ctx, query, args...)
	} else {
		result, err = tx.ExecContext(ctx, query, args...)
	}
	if err != nil {
		return fmt.Errorf("pgapproval: change approval state: %w", err)
	}
	n, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("pgapproval: change approval state: %w", err)
	}
	if n != 1 {
		return ErrNotFound
	}
	return nil
}

func validate(approval Approval) error {
	if approval.ExpiresAt.IsZero() {
		return errors.New("pgapproval: zero expiry")
	}
	return validateBinding(approval)
}

func validateBinding(approval Approval) error {
	k := approval.Key
	for _, field := range [...]string{approval.ID, approval.GrantID, k.Application, k.Subject, k.Issuer, k.Tenant, k.Client, k.Delegation, k.Method, k.OperationID} {
		if field == "" || len(field) > 1024 || strings.TrimSpace(field) != field || strings.ContainsRune(field, 0) {
			return errors.New("pgapproval: invalid approval binding")
		}
	}
	if approval.Revision == 0 || approval.Revision > math.MaxInt64 {
		return errors.New("pgapproval: invalid principal revision")
	}
	return nil
}

func canonicalExpiry(expiry time.Time) time.Time {
	return expiry.UTC().Truncate(time.Microsecond)
}
