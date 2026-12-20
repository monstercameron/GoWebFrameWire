//go:build !js || !wasm

// Package delivery adapts Wire identity to Werks' per-frame SSE delivery guard.
package delivery

import (
	"context"
	"errors"
	"time"

	"github.com/monstercameron/GoWebFrameWerks/rpc"
	"github.com/monstercameron/GoWebFrameWire/identity"
)

// RevisionFunc returns the application's current credential revision. A
// provider error denies delivery; revisions must change on logout, rotation,
// or a user switch.
type RevisionFunc func(context.Context, identity.Principal) (uint64, error)

// ResourceFunc reauthorizes the stream's resource before each queued SSE frame.
type ResourceFunc func(context.Context, identity.Principal, *rpc.Call) error

// Guard checks the fixed request identity and current application revision
// before Werks writes each queued SSE frame. The zero value denies delivery.
type Guard struct {
	revision RevisionFunc
	resource ResourceFunc
	bound    time.Duration
}

// New creates a guard. A non-positive bound uses Werks' five second default.
func New(revision RevisionFunc, resource ResourceFunc, bound time.Duration) (*Guard, error) {
	if revision == nil || resource == nil {
		return nil, errors.New("delivery revision and resource checks are required")
	}
	return &Guard{revision: revision, resource: resource, bound: bound}, nil
}

// HTTPOptions configures both pre-header admission and per-frame checks.
// Pass the result to a Werks binding's HTTPHandler. The callbacks must
// respect cancellation and never debit a second operation quota.
func (g *Guard) HTTPOptions() []rpc.HTTPHandlerOption {
	var bound time.Duration
	if g != nil {
		bound = g.bound
	}
	return []rpc.HTTPHandlerOption{
		rpc.WithStreamAdmission(g.check),
		rpc.WithStreamDeliveryCheck(g.check, bound),
	}
}

func (g *Guard) check(ctx context.Context, call *rpc.Call) error {
	if g == nil || g.revision == nil || g.resource == nil || call == nil {
		return &rpc.StatusError{Status: 503, Code: "unavailable", Message: "stream checks unavailable"}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	p, ok := identity.From(ctx)
	if !ok {
		return &rpc.StatusError{Status: 401, Code: "unauthenticated", Message: "authentication required"}
	}
	revision, err := g.revision(ctx, p)
	if err != nil {
		return &rpc.StatusError{Status: 503, Code: "unavailable", Message: "stream checks unavailable"}
	}
	if revision != p.Revision {
		return &rpc.StatusError{Status: 401, Code: "unauthenticated", Message: "credential expired"}
	}
	if err := g.resource(ctx, p, call); err != nil {
		return &rpc.StatusError{Status: 403, Code: "permission_denied", Message: "access denied"}
	}
	if !time.Now().Before(p.ExpiresAt) {
		return &rpc.StatusError{Status: 401, Code: "unauthenticated", Message: "credential expired"}
	}
	return ctx.Err()
}
