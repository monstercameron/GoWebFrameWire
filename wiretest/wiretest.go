//go:build !js || !wasm

// Package wiretest supplies test-only identities for real Wire handlers.
// Never install its fixed credential provider in a deployed application.
package wiretest

import (
	"context"
	"net/http"
	"slices"
	"testing"
	"time"

	"github.com/monstercameron/GoWebFrameWerks/rpc"
	"github.com/monstercameron/GoWebFrameWire/identity"
	wire "github.com/monstercameron/GoWebFrameWire/wire"
)

// Caller emulates one bearer credential for tests. The application must
// register it with WithAuthenticator and supply a future expiry on User.
type Caller struct {
	User    identity.Principal
	Token   string
	Outcome identity.Outcome
}

// Authenticate checks the fixture token and configured audience before
// returning the selected outcome. Missing credentials always fail closed.
func (c Caller) Authenticate(ctx context.Context, cred identity.Credential, audience string) (identity.Principal, identity.Outcome) {
	if ctx.Err() != nil {
		return identity.Principal{}, identity.Unavailable()
	}
	if c.Token == "" || audience == "" || audience != c.User.Audience || cred.Header().Get("Authorization") != "Bearer "+c.Token {
		return identity.Principal{}, identity.Unauthenticated()
	}
	p := c.User
	p.Scopes = slices.Clone(p.Scopes)
	return p, c.Outcome
}

// New builds a server and registers bounded shutdown with the test.
func New(t testing.TB, opts ...wire.Option) *wire.Server {
	t.Helper()
	s, err := wire.New(opts...)
	if err != nil {
		t.Fatalf("wire.New: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := s.Shutdown(ctx); err != nil {
			t.Errorf("wire shutdown: %v", err)
		}
	})
	return s
}

// Invoke authenticates the fixture through s and dispatches the registered
// procedure through the real Werks binding, including its admission policy.
func Invoke[In, Out any](ctx context.Context, s *wire.Server, c Caller, proc wire.Unary[In, Out], in In) (Out, error) {
	var zero Out
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	cred, err := identity.NewCredential(http.Header{"Authorization": {"Bearer " + c.Token}})
	if err != nil {
		return zero, err
	}
	ctx, err = s.Authenticate(ctx, cred, c.User.Audience)
	if err != nil {
		return zero, err
	}
	return rpc.Invoke[In, Out](ctx, s.Binding(), proc, in)
}
