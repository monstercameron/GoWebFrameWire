// Package feedcommit demonstrates one PostgreSQL transaction for an approved,
// replay-safe feed post, its outbox event and its summary job.
package feedcommit

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/monstercameron/GoWebFrameWerks/rpc"
	"github.com/monstercameron/GoWebFrameWire/identity"
	"github.com/monstercameron/GoWebFrameWire/providers/sql/pgapproval"
	"github.com/monstercameron/GoWebFrameWire/providers/sql/pgevent"
	"github.com/monstercameron/GoWebFrameWire/providers/sql/pggrant"
	"github.com/monstercameron/GoWebFrameWire/providers/sql/pgjob"
	"github.com/monstercameron/GoWebFrameWire/providers/sql/pgreplay"
)

const publicReceipt = `{"status":"created"}`

const (
	applicationID = "feed-app"
	postMethod    = "feed.Post"
	delegation    = "agent"
)

// Post contains the private application data for one feed write.
type Post struct {
	FeedID string
	Body   []byte
}

// Result is the safe response returned for a newly committed or replayed post.
type Result struct {
	PublicBytes []byte
	Replayed    bool
}

// Service composes PostgreSQL providers over a caller-owned pool. The caller
// installs every schema explicitly and owns the pool's lifetime.
type Service struct {
	pool      *sql.DB
	audience  string
	approvals *pgapproval.Store
	grants    *pggrant.Store
	events    *pgevent.Topic[feedEvent]
	jobs      *pgjob.Queue
}

type feedEvent struct {
	PostID string `json:"post_id"`
}

// New returns a feed commit service. It does not apply schema or take pool
// ownership.
func New(pool *sql.DB) (*Service, error) {
	return NewForAudience(pool, "feed")
}

// NewForAudience returns a feed commit service bound to one exact credential
// audience. It does not apply schema or take pool ownership.
func NewForAudience(pool *sql.DB, audience string) (*Service, error) {
	if pool == nil {
		return nil, errors.New("feedcommit: database pool is required")
	}
	if audience == "" || strings.TrimSpace(audience) != audience {
		return nil, errors.New("feedcommit: a trimmed audience is required")
	}
	approvals, err := pgapproval.New(pool)
	if err != nil {
		return nil, err
	}
	grants, err := pggrant.New(pool)
	if err != nil {
		return nil, err
	}
	events, err := pgevent.New[feedEvent](pool)
	if err != nil {
		return nil, err
	}
	jobs, err := pgjob.New(pool, 5, time.Second, time.Minute)
	if err != nil {
		return nil, err
	}
	return &Service{pool: pool, audience: audience, approvals: approvals, grants: grants, events: events, jobs: jobs}, nil
}

// Prepare records a pending approval for the exact canonical post and replay
// key after checking that the delegated grant is still live. The returned
// reference is opaque and expires no later than five minutes or the caller's
// credential, whichever comes first.
func (s *Service) Prepare(ctx context.Context, principal identity.Principal, operationID string, post Post) (string, error) {
	if err := s.validateDelegated(ctx, principal, operationID, post); err != nil {
		return "", err
	}
	current, err := s.grants.Revision(ctx, principal)
	if err != nil {
		return "", fmt.Errorf("feedcommit: check delegated grant: %w", err)
	}
	if current != principal.Revision {
		return "", pggrant.ErrConflict
	}
	input, err := canonicalPost(post)
	if err != nil {
		return "", fmt.Errorf("feedcommit: encode prepared post: %w", err)
	}
	if len(input) > pgapproval.MaxInputBytes {
		return "", errors.New("feedcommit: post exceeds approval limit")
	}
	referenceBytes := make([]byte, 32)
	if _, err := rand.Read(referenceBytes); err != nil {
		return "", fmt.Errorf("feedcommit: create approval reference: %w", err)
	}
	reference := base64.RawURLEncoding.EncodeToString(referenceBytes)
	now := time.Now()
	expiresAt := now.Add(5 * time.Minute)
	if principal.ExpiresAt.Before(expiresAt) {
		expiresAt = principal.ExpiresAt
	}
	key := replayKey(principal, operationID)
	approval := pgapproval.Approval{
		ID: reference, Key: key, GrantID: principal.GrantID, Revision: principal.Revision,
		Digest: rpc.ReplayDigest(input), ExpiresAt: expiresAt,
	}
	if err := s.approvals.Prepare(ctx, approval, input); err != nil {
		return "", err
	}
	return reference, nil
}

// CheckApproval returns a trusted binding for an exact, confirmed post after
// rechecking the caller's current delegated authority. It does not commit the
// post, so callers can pass the result to rpc.Invoke.
func (s *Service) CheckApproval(ctx context.Context, principal identity.Principal, reference, operationID string, post Post) (pgapproval.Approval, error) {
	if err := s.validateDelegated(ctx, principal, operationID, post); err != nil {
		return pgapproval.Approval{}, err
	}
	input, err := canonicalPost(post)
	if err != nil {
		return pgapproval.Approval{}, fmt.Errorf("feedcommit: encode checked post: %w", err)
	}
	if len(input) > pgapproval.MaxInputBytes {
		return pgapproval.Approval{}, errors.New("feedcommit: post exceeds approval limit")
	}
	current, err := s.grants.Revision(ctx, principal)
	if err != nil {
		return pgapproval.Approval{}, fmt.Errorf("feedcommit: check delegated grant: %w", err)
	}
	if current != principal.Revision {
		return pgapproval.Approval{}, pggrant.ErrConflict
	}
	return s.approvals.Resume(ctx, reference, replayKey(principal, operationID), principal.GrantID, principal.Revision, input)
}

func (s *Service) validateDelegated(ctx context.Context, principal identity.Principal, operationID string, post Post) error {
	if s == nil || s.pool == nil || s.approvals == nil || s.grants == nil || ctx == nil ||
		principal.Audience != s.audience || !principal.Delegated || principal.ExpiresAt.IsZero() || !time.Now().Before(principal.ExpiresAt) ||
		!slices.Contains(principal.Scopes, "feed:write") || !validID(operationID) || !validID(post.FeedID) ||
		!validID(principal.Tenant) || len(post.Body) == 0 || len(post.Body) > pgapproval.MaxInputBytes {
		return errors.New("feedcommit: invalid delegated post")
	}
	return nil
}

func replayKey(principal identity.Principal, operationID string) rpc.ReplayKey {
	application := applicationID
	if principal.Audience != "feed" {
		application += ":" + principal.Audience
	}
	return rpc.ReplayKey{
		Application: application, Tenant: principal.Tenant, Issuer: principal.Issuer, Subject: principal.Subject,
		Client: principal.ClientID, Delegation: delegation, Method: postMethod, OperationID: operationID,
	}
}

// Resume resolves an opaque reference against the verified agent and exact
// post. The operation ID stays stable across retries. Commit rechecks the
// grant under lock and admits a consumed approval only for authorized replay.
func (s *Service) Resume(ctx context.Context, principal identity.Principal, reference, operationID string, post Post) (Result, error) {
	approval, err := s.CheckApproval(ctx, principal, reference, operationID, post)
	if err != nil {
		return Result{}, err
	}
	return s.Commit(ctx, principal, approval, post)
}

// Commit writes an approved post and its event and job atomically. It locks
// current grant authority before either executing or returning a stored result.
// The caller must supply a verified principal and a trusted approval binding.
// This example grants feed:write access to every feed in the caller's tenant.
// A repeated operation returns the same public bytes after reauthorization.
func (s *Service) Commit(ctx context.Context, principal identity.Principal, approval pgapproval.Approval, post Post) (Result, error) {
	if s == nil || s.pool == nil || ctx == nil || !validID(post.FeedID) || !validID(principal.Tenant) || len(post.Body) == 0 || len(post.Body) > pgapproval.MaxInputBytes {
		return Result{}, errors.New("feedcommit: incomplete post request")
	}
	if principal.Audience != s.audience || !slices.Contains(principal.Scopes, "feed:write") ||
		!principal.Delegated || principal.ExpiresAt.IsZero() || !time.Now().Before(principal.ExpiresAt) ||
		approval.GrantID != principal.GrantID || approval.Revision != principal.Revision ||
		approval.Key.Application != replayKey(principal, approval.Key.OperationID).Application || approval.Key.Method != postMethod ||
		approval.Key.Delegation != delegation || !validID(approval.Key.OperationID) || approval.ID == "" ||
		!samePrincipalScope(approval.Key, principal) ||
		!time.Now().Before(approval.ExpiresAt) {
		return Result{}, errors.New("feedcommit: grant or approval does not authorize post")
	}
	input, err := canonicalPost(post)
	if err != nil {
		return Result{}, fmt.Errorf("feedcommit: encode approved post: %w", err)
	}
	if len(input) > pgapproval.MaxInputBytes || approval.Digest != rpc.ReplayDigest(input) {
		return Result{}, errors.New("feedcommit: approval does not match feed and body")
	}

	tx, err := s.pool.BeginTx(ctx, nil)
	if err != nil {
		return Result{}, fmt.Errorf("feedcommit: begin transaction: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	outcome, err := pgreplay.New(tx).Claim(ctx, approval.Key, rpc.ReplayDigest(input), time.Now().Add(time.Hour))
	if err != nil {
		return Result{}, err
	}
	if err := pggrant.Lock(ctx, tx, principal); err != nil {
		return Result{}, err
	}
	// Either lock can wait long enough to outlive an otherwise valid request.
	if !time.Now().Before(principal.ExpiresAt) || !time.Now().Before(approval.ExpiresAt) {
		return Result{}, errors.New("feedcommit: expired continuation")
	}
	grantRef := grantDigest(principal)
	approvalRef := rpc.ReplayDigest([]byte(approval.ID))
	switch outcome.State {
	case rpc.ReplayAcquired:
		if err := s.approvals.Consume(ctx, tx, approval); err != nil {
			return Result{}, err
		}
		_, err := tx.ExecContext(ctx, `INSERT INTO feed_posts (tenant, feed_id, post_id, body)
			VALUES ($1, $2, $3, $4)`, principal.Tenant, post.FeedID, approval.Key.OperationID, post.Body)
		if err != nil {
			return Result{}, fmt.Errorf("feedcommit: insert post: %w", err)
		}
		stream := principal.Tenant + "/" + post.FeedID
		if _, err := s.events.Publish(ctx, tx, stream, feedEvent{PostID: approval.Key.OperationID}); err != nil {
			return Result{}, err
		}
		if err := s.jobs.Enqueue(ctx, tx, principal.Tenant, "summary/"+approval.Key.OperationID,
			time.Now(), []byte(approval.Key.OperationID)); err != nil {
			return Result{}, err
		}
		replay := rpc.ReplayResult{
			Version: 1, Status: 201, PublicBytes: []byte(publicReceipt),
			GrantDigest: grantRef, ApprovalDigest: approvalRef,
			ExpiresAt: time.Now().Add(time.Hour),
		}
		if err := outcome.Claim.Complete(ctx, replay); err != nil {
			return Result{}, err
		}
		if err := outcome.Claim.Commit(ctx); err != nil {
			return Result{}, err
		}
		if err := tx.Commit(); err != nil {
			return Result{}, fmt.Errorf("feedcommit: commit transaction: %w", err)
		}
		return Result{PublicBytes: append([]byte(nil), replay.PublicBytes...)}, nil
	case rpc.ReplayReplayed:
		if outcome.Result == nil || !outcome.Result.Authorizes(grantRef, approvalRef, time.Now()) {
			return Result{}, errors.New("feedcommit: stored result is not authorized")
		}
		if err := tx.Commit(); err != nil {
			return Result{}, fmt.Errorf("feedcommit: finish replay transaction: %w", err)
		}
		return Result{PublicBytes: append([]byte(nil), outcome.Result.PublicBytes...), Replayed: true}, nil
	default:
		return Result{}, fmt.Errorf("feedcommit: replay state %d cannot be committed", outcome.State)
	}
}

// Delimiter-free components keep tenant/feed stream names unambiguous.
func validID(id string) bool {
	return id != "" && len(id) <= 256 && utf8.ValidString(id) && !strings.ContainsAny(id, "/\x00")
}

func samePrincipalScope(key rpc.ReplayKey, principal identity.Principal) bool {
	return key.Tenant == principal.Tenant && key.Issuer == principal.Issuer &&
		key.Subject == principal.Subject && key.Client == principal.ClientID && key.Delegation != ""
}

func canonicalPost(post Post) ([]byte, error) {
	return json.Marshal(struct {
		FeedID  string `json:"feed_id"`
		Body    []byte `json:"body"`
		Version uint8  `json:"version"`
	}{Version: 1, FeedID: post.FeedID, Body: post.Body})
}

func grantDigest(principal identity.Principal) [32]byte {
	value, _ := json.Marshal(struct {
		Tenant   string `json:"tenant"`
		Subject  string `json:"subject"`
		Issuer   string `json:"issuer"`
		Audience string `json:"audience"`
		Client   string `json:"client"`
		Grant    string `json:"grant"`
		Revision uint64 `json:"revision"`
	}{principal.Tenant, principal.Subject, principal.Issuer, principal.Audience,
		principal.ClientID, principal.GrantID, principal.Revision})
	return rpc.ReplayDigest(value)
}
