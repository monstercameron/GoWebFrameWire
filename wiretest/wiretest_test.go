//go:build !js || !wasm

package wiretest_test

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/monstercameron/GoWebFrameWerks/rpc"
	wire "github.com/monstercameron/GoWebFrameWire"
	"github.com/monstercameron/GoWebFrameWire/identity"
	"github.com/monstercameron/GoWebFrameWire/wiretest"
)

func TestInvokeUsesServerAuthority(t *testing.T) {
	contract := rpc.NewRegistry()
	query := rpc.Query[int, int](contract, "feed.count")
	for _, subject := range []string{"ada", "kim"} {
		t.Run(subject, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				caller := wiretest.Caller{Token: "fixture-" + subject, User: identity.Principal{
					Subject: subject, Audience: "feed", Issuer: "test", ExpiresAt: time.Now().Add(time.Minute),
				}, Outcome: identity.Allow()}
				calls := 0
				s := wiretest.New(t, wire.WithRegistry(contract), wire.WithAuthenticator("feed", caller),
					wire.WithProcedure(query, func(ctx context.Context, n int) (int, error) {
						calls++
						p, ok := identity.From(ctx)
						if !ok || p.Subject != subject {
							t.Error("incorrect handler identity")
						}
						return n + 1, nil
					}, func(_ context.Context, p identity.Principal) identity.Outcome {
						if p.Subject != subject {
							return identity.Deny("")
						}
						return identity.Allow()
					}))
				got, err := wiretest.Invoke(t.Context(), s, caller, query, 41)
				if err != nil || got != 42 {
					t.Fatalf("got %d, %v, want 42, nil", got, err)
				}
				other := caller
				other.User.Audience = "different"
				if _, err := wiretest.Invoke(t.Context(), s, other, query, 0); err == nil {
					t.Error("wrong audience accepted")
				}
				other = caller
				other.Token = "unregistered"
				if _, err := wiretest.Invoke(t.Context(), s, other, query, 0); err == nil {
					t.Error("wrong token accepted")
				}
				ctx, cancel := context.WithCancel(t.Context())
				cancel()
				if _, err := wiretest.Invoke(ctx, s, caller, query, 0); !errors.Is(err, context.Canceled) {
					t.Errorf("canceled call got %v", err)
				}
				<-time.After(time.Minute)
				if _, err := wiretest.Invoke(t.Context(), s, caller, query, 0); err == nil {
					t.Error("expired user accepted")
				}
				if calls != 1 {
					t.Fatalf("calls = %d, want 1", calls)
				}
			})
		})
	}
}
