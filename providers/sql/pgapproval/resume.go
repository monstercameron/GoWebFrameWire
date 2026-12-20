package pgapproval

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/monstercameron/GoWebFrameWerks/rpc"
)

// Resume retrieves a live trusted binding for a previously confirmed operation.
// It accepts approved and consumed records so an authorized replay can recover
// the binding on another app instance. It does not authorize an effect: callers
// must still claim replay transactionally, lock current grant authority with
// pggrant.Lock, and consume an approved record in the same transaction as a
// new effect and its replay result. A consumed binding can never authorize a
// new write.
func (s *Store) Resume(ctx context.Context, id string, key rpc.ReplayKey, grantID string, revision uint64, input []byte) (Approval, error) {
	if s == nil || s.db == nil || ctx == nil {
		return Approval{}, errors.New("pgapproval: unavailable store or context")
	}
	approval := Approval{ID: id, Key: key, GrantID: grantID, Revision: revision}
	if len(input) == 0 || len(input) > MaxInputBytes || validateBinding(approval) != nil {
		return Approval{}, ErrNotFound
	}
	approval.Digest = rpc.ReplayDigest(input)
	operation := key.Digest()
	// Every caller-supplied field must match. Only the stored expiry is missing
	// from the binding, so the query never returns the private reviewed input.
	err := s.db.QueryRowContext(ctx, `SELECT expires_at FROM wire_approvals
		WHERE id = $1 AND app = $2 AND tenant = $3 AND issuer = $4 AND subject = $5
		AND client = $6 AND delegation = $7 AND method = $8 AND operation_id = $9
		AND grant_id = $10 AND principal_revision = $11 AND digest = $12 AND input = $13
		AND operation_digest=$14 AND state IN ('approved', 'consumed') AND expires_at > clock_timestamp()`,
		id, key.Application, key.Tenant, key.Issuer, key.Subject, key.Client,
		key.Delegation, key.Method, key.OperationID, grantID, int64(revision), approval.Digest[:], input, operation[:]).Scan(&approval.ExpiresAt)
	if errors.Is(err, sql.ErrNoRows) {
		return Approval{}, ErrNotFound
	}
	if err != nil {
		return Approval{}, fmt.Errorf("pgapproval: resume approval: %w", err)
	}
	return approval, nil
}
