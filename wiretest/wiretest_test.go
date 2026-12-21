//go:build !js || !wasm

package wiretest_test

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/monstercameron/GoWebFrameWerks/rpc"
	"github.com/monstercameron/GoWebFrameWire/cache"
	"github.com/monstercameron/GoWebFrameWire/identity"
	"github.com/monstercameron/GoWebFrameWire/store"
	wire "github.com/monstercameron/GoWebFrameWire/wire"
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
				deadlineCtx, cancelDeadline := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
				defer cancelDeadline()
				if _, err := wiretest.Invoke(deadlineCtx, s, caller, query, 0); !errors.Is(err, context.DeadlineExceeded) {
					t.Errorf("expired deadline call got %v", err)
				}
				foreign := rpc.Query[int, int](rpc.NewRegistry(), "feed.foreign")
				if _, err := wiretest.Invoke(t.Context(), s, caller, foreign, 0); err == nil {
					t.Error("foreign procedure accepted")
				}
				synctest.Sleep(time.Minute)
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

func TestInvokeUnavailableAuthenticatorFailsClosed(t *testing.T) {
	contract := rpc.NewRegistry()
	query := rpc.Query[int, int](contract, "feed.unavailable")
	calls := 0
	caller := wiretest.Caller{Token: "fixture-unavailable", User: identity.Principal{
		Subject: "ada", Audience: "feed", Issuer: "test", ExpiresAt: time.Now().Add(time.Minute),
	}, Outcome: identity.Unavailable()}
	s := wiretest.New(t, wire.WithRegistry(contract), wire.WithAuthenticator("feed", caller),
		wire.WithProcedure(query, func(context.Context, int) (int, error) {
			calls++
			return 1, nil
		}, func(context.Context, identity.Principal) identity.Outcome { return identity.Allow() }))
	if _, err := wiretest.Invoke(t.Context(), s, caller, query, 0); err == nil {
		t.Fatal("unavailable authenticator returned no error")
	}
	if calls != 0 {
		t.Fatalf("handler calls = %d, want 0 after authentication failure", calls)
	}
}

func TestInvokePreservesRegisteredPolicyDenial(t *testing.T) {
	contract := rpc.NewRegistry()
	query := rpc.Query[int, int](contract, "feed.denied")
	calls := 0
	caller := wiretest.Caller{Token: "fixture-denied", User: identity.Principal{
		Subject: "ada", Audience: "feed", Issuer: "test", ExpiresAt: time.Now().Add(time.Minute),
	}, Outcome: identity.Allow()}
	s := wiretest.New(t, wire.WithRegistry(contract), wire.WithAuthenticator("feed", caller),
		wire.WithProcedure(query, func(context.Context, int) (int, error) {
			calls++
			return 1, nil
		}, func(context.Context, identity.Principal) identity.Outcome { return identity.Deny("") }))
	if _, err := wiretest.Invoke(t.Context(), s, caller, query, 0); err == nil {
		t.Fatal("denied procedure returned no error")
	}
	if calls != 0 {
		t.Fatalf("handler calls = %d, want 0 after policy denial", calls)
	}
}

func TestInvokeSetupFailureIsReported(t *testing.T) {
	if _, err := wire.New(wire.WithDrainDelay(-time.Second)); err == nil {
		t.Fatal("wire.New() error = nil, want invalid setup error")
	}
}

func TestMemoryReaderHasStableBoundedScopedPages(t *testing.T) {
	reader, err := wiretest.NewMemoryReader([]wiretest.ReaderRecord[string]{
		{Scope: store.Scope{Tenant: "tenant-a", Principal: "ada"}, Key: "c", Record: store.Record[string]{Value: "C", Revision: 3}},
		{Scope: store.Scope{Tenant: "tenant-a", Principal: "ada"}, Key: "a", Record: store.Record[string]{Value: "A", Revision: 1}},
		{Scope: store.Scope{Tenant: "tenant-a", Principal: "kim"}, Key: "b", Record: store.Record[string]{Value: "other", Revision: 2}},
		{Scope: store.Scope{Tenant: "tenant-a", Principal: "ada"}, Key: "b", Record: store.Record[string]{Value: "B", Revision: 2}},
	}, 2)
	if err != nil {
		t.Fatal(err)
	}
	scope := store.Scope{Tenant: "tenant-a", Principal: "ada"}
	first, err := reader.List(t.Context(), scope, "", 2)
	if err != nil || len(first.Items) != 2 || first.Items[0].Value != "A" || first.Items[1].Value != "B" || first.Next == "" {
		t.Fatalf("first page = (%+v, %v), want A, B and continuation", first, err)
	}
	second, err := reader.List(t.Context(), scope, first.Next, 2)
	if err != nil || len(second.Items) != 1 || second.Items[0].Value != "C" || second.Next != "" {
		t.Fatalf("second page = (%+v, %v), want C and no continuation", second, err)
	}
	if _, err := reader.List(t.Context(), store.Scope{Tenant: scope.Tenant, Principal: "kim"}, first.Next, 2); !errors.Is(err, store.ErrInvalidCursor) {
		t.Fatalf("other principal cursor got %v, want invalid cursor", err)
	}
	if _, err := reader.List(t.Context(), scope, "", 3); !errors.Is(err, store.ErrInvalidArgument) {
		t.Fatalf("oversized page got %v, want invalid argument", err)
	}
}

func TestInvokeUsesMemoryReaderAndBoundedCacheScopes(t *testing.T) {
	reader, err := wiretest.NewMemoryReader([]wiretest.ReaderRecord[string]{
		{Scope: store.Scope{Tenant: "tenant-a", Principal: "ada"}, Key: "same", Record: store.Record[string]{Value: "ada value", Revision: 1}},
		{Scope: store.Scope{Tenant: "tenant-a", Principal: "kim"}, Key: "same", Record: store.Record[string]{Value: "kim value", Revision: 1}},
	}, 4)
	if err != nil {
		t.Fatal(err)
	}
	values, err := cache.New(cache.Limits[string]{Entries: 2, Bytes: 1024, Pending: 2, Size: func(value string) int64 { return int64(len(value)) }})
	if err != nil {
		t.Fatal(err)
	}
	contract := rpc.NewRegistry()
	query := rpc.Query[string, string](contract, "fixture.read")
	var callers []wiretest.Caller
	for _, subject := range []string{"ada", "kim"} {
		callers = append(callers, wiretest.Caller{Token: "fixture-" + subject, User: identity.Principal{
			Subject: subject, Tenant: "tenant-a", Audience: "fixture", Issuer: "test", ExpiresAt: time.Now().Add(time.Minute),
		}, Outcome: identity.Allow()})
	}
	s := wiretest.New(t, wire.WithRegistry(contract),
		wire.WithAuthenticator("fixture", callerSet(callers)),
		wire.WithProcedure(query, func(ctx context.Context, key string) (string, error) {
			principal, ok := identity.From(ctx)
			if !ok {
				return "", errors.New("missing principal")
			}
			scope := store.Scope{Tenant: principal.Tenant, Principal: principal.Subject}
			cacheKey := cache.Key{Scope: scope.Tenant + "/" + scope.Principal + "/read", Name: key}
			record, err := values.Load(ctx, cacheKey, time.Minute, func(ctx context.Context) (string, error) {
				item, err := reader.Read(ctx, scope, key)
				return item.Value, err
			})
			return record, err
		}, func(context.Context, identity.Principal) identity.Outcome { return identity.Allow() }))
	for i, want := range []string{"ada value", "kim value", "ada value"} {
		caller := callers[i%2]
		got, err := wiretest.Invoke(t.Context(), s, caller, query, "same")
		if err != nil || got != want {
			t.Fatalf("call %d got (%q, %v), want (%q, nil)", i, got, err, want)
		}
	}
}

type callerSet []wiretest.Caller

func (cs callerSet) Authenticate(ctx context.Context, credential identity.Credential, audience string) (identity.Principal, identity.Outcome) {
	for _, caller := range cs {
		if credential.Header().Get("Authorization") == "Bearer "+caller.Token {
			return caller.Authenticate(ctx, credential, audience)
		}
	}
	return identity.Principal{}, identity.Unauthenticated()
}
