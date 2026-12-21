//go:build !js || !wasm

package wire_test

import (
	"context"
	"errors"
	"testing"

	"github.com/monstercameron/GoWebFrameWerks/rpc"
	"github.com/monstercameron/GoWebFrameWire/identity"
	wire "github.com/monstercameron/GoWebFrameWire/wire"
)

func admissionTestOperation(t *testing.T, name string) identity.Operation {
	t.Helper()
	op, err := identity.NewOperation(name)
	if err != nil {
		t.Fatal(err)
	}
	return op
}

func TestBindAdmissionRejectsInvalidRegistrations(t *testing.T) {
	contract := rpc.NewRegistry()
	query := rpc.Query[rpcInput, rpcOutput](contract, "wire.admission.query")
	other := rpc.NewRegistry()
	foreign := rpc.Query[rpcInput, rpcOutput](other, query.Name())
	provider := &authResult{principal: authPrincipal(), outcome: identity.Allow()}
	check := func(context.Context, identity.Principal) identity.Outcome { return identity.Allow() }
	handler := func(context.Context, rpcInput) (rpcOutput, error) { return rpcOutput{}, nil }
	newServer := func(t *testing.T, opts ...wire.Option) *wire.Server {
		t.Helper()
		server, err := wire.New(opts...)
		if err != nil {
			t.Fatal(err)
		}
		return server
	}
	protected := func(proc wire.Unary[rpcInput, rpcOutput]) []wire.Option {
		return []wire.Option{
			wire.WithAuthenticator("web-app", provider),
			wire.WithRegistry(contract),
			wire.WithProcedure(proc, handler, check),
		}
	}

	t.Run("missing", func(t *testing.T) {
		server := newServer(t, wire.WithRegistry(rpc.NewRegistry()))
		if _, err := wire.BindAdmission(server, query); err == nil {
			t.Fatal("BindAdmission for an unregistered query succeeded")
		}
	})
	t.Run("public", func(t *testing.T) {
		server := newServer(t,
			wire.WithAuthenticator("web-app", provider),
			wire.WithRegistry(contract),
			wire.WithPublicProcedure(query, handler),
		)
		if _, err := wire.BindAdmission(server, query); err == nil {
			t.Fatal("BindAdmission for a public query succeeded")
		}
	})
	t.Run("foreign same name", func(t *testing.T) {
		server := newServer(t, protected(query)...)
		if _, err := wire.BindAdmission(server, foreign); err == nil {
			t.Fatal("BindAdmission for a same-name foreign query succeeded")
		}
	})
	t.Run("typed nil", func(t *testing.T) {
		server := newServer(t, protected(query)...)
		var missing wire.Unary[rpcInput, rpcOutput] = (*rpc.QueryDef[rpcInput, rpcOutput])(nil)
		if _, err := wire.BindAdmission(server, missing); err == nil {
			t.Fatal("BindAdmission for a typed nil query succeeded")
		}
	})
}

func TestBindAdmissionDenialPrecedesCallback(t *testing.T) {
	contract := rpc.NewRegistry()
	query := rpc.Query[rpcInput, rpcOutput](contract, "wire.admission.denied")
	provider := &authResult{principal: authPrincipal(), outcome: identity.Allow()}
	checks := 0
	server, err := wire.New(
		wire.WithAuthenticator("web-app", provider),
		wire.WithRegistry(contract),
		wire.WithProcedure(query, func(context.Context, rpcInput) (rpcOutput, error) {
			t.Fatal("registered RPC handler ran after denied admission")
			return rpcOutput{}, nil
		}, func(context.Context, identity.Principal) identity.Outcome {
			checks++
			return identity.Deny("")
		}),
	)
	if err != nil {
		t.Fatal(err)
	}
	admit, err := wire.BindAdmission(server, query)
	if err != nil {
		t.Fatal(err)
	}
	ctx, err := server.Authenticate(context.Background(), validCredential(t), "web-app")
	if err != nil {
		t.Fatal(err)
	}
	called := false
	err = admit(ctx, func(context.Context) error {
		called = true
		return nil
	})
	if err == nil || called || checks != 1 {
		t.Fatalf("BindAdmission() = (%v, callback=%t, checks=%d), want denial, callback=false, checks=1", err, called, checks)
	}
}

func TestBindAdmissionInvokesOnceUnderOneSlotAndRechecks(t *testing.T) {
	contract := rpc.NewRegistry()
	query := rpc.Query[rpcInput, rpcOutput](contract, "wire.admission.invoke")
	provider := &authResult{principal: authPrincipal(), outcome: identity.Allow()}
	limiter := rpc.NewConcurrencyLimiter(rpc.ConcurrencyConfig{MaxInFlight: 1})
	checks := 0
	server, err := wire.New(
		wire.WithAuthenticator("web-app", provider),
		wire.WithRegistry(contract),
		wire.WithProcedure(query, func(_ context.Context, in rpcInput) (rpcOutput, error) {
			return rpcOutput{Value: "ok:" + in.Value}, nil
		}, func(context.Context, identity.Principal) identity.Outcome {
			checks++
			return identity.Allow()
		}),
		wire.WithLimits(admissionTestOperation(t, query.Name()), wire.WithConcurrency(limiter)),
	)
	if err != nil {
		t.Fatal(err)
	}
	admit, err := wire.BindAdmission(server, query)
	if err != nil {
		t.Fatal(err)
	}
	ctx, err := server.Authenticate(context.Background(), validCredential(t), "web-app")
	if err != nil {
		t.Fatal(err)
	}
	for i := range 2 {
		err := admit(ctx, func(admitted context.Context) error {
			if got := limiter.InFlight(); got != 1 {
				t.Fatalf("InFlight() before Invoke = %d, want 1", got)
			}
			principal, ok := identity.From(admitted)
			if !ok || principal.Subject != "user-1" {
				t.Fatalf("admitted identity = (%q, %t), want user-1", principal.Subject, ok)
			}
			got, err := rpc.Invoke[rpcInput, rpcOutput](admitted, server.Binding(), query, rpcInput{Value: "call"})
			if err != nil || got.Value != "ok:call" {
				t.Fatalf("Invoke() = (%q, %v), want (ok:call, nil)", got.Value, err)
			}
			if got := limiter.InFlight(); got != 1 {
				t.Fatalf("InFlight() after Invoke = %d, want 1", got)
			}
			return nil
		})
		if err != nil {
			t.Fatalf("BindAdmission call %d error = %v", i+1, err)
		}
		if got := limiter.InFlight(); got != 0 {
			t.Fatalf("InFlight() after call %d = %d, want 0", i+1, got)
		}
		if checks != i+1 {
			t.Fatalf("admission checks after call %d = %d, want %d", i+1, checks, i+1)
		}
	}
}

func TestBindAdmissionAcceptsProtectedAction(t *testing.T) {
	contract := rpc.NewRegistry()
	action := rpc.Action[rpcInput, rpcOutput](contract, "wire.admission.action")
	provider := &authResult{principal: authPrincipal(), outcome: identity.Allow()}
	checks := 0
	server, err := wire.New(
		wire.WithAuthenticator("web-app", provider),
		wire.WithRegistry(contract),
		wire.WithProcedure(action, func(_ context.Context, in rpcInput) (rpcOutput, error) {
			return rpcOutput{Value: "action:" + in.Value}, nil
		}, func(context.Context, identity.Principal) identity.Outcome {
			checks++
			return identity.Allow()
		}),
	)
	if err != nil {
		t.Fatal(err)
	}
	admit, err := wire.BindAdmission(server, action)
	if err != nil {
		t.Fatal(err)
	}
	ctx, err := server.Authenticate(context.Background(), validCredential(t), "web-app")
	if err != nil {
		t.Fatal(err)
	}
	err = admit(ctx, func(admitted context.Context) error {
		got, err := rpc.Invoke[rpcInput, rpcOutput](admitted, server.Binding(), action, rpcInput{Value: "write"})
		if err != nil || got.Value != "action:write" {
			t.Fatalf("Invoke() = (%q, %v), want (action:write, nil)", got.Value, err)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if checks != 1 {
		t.Fatalf("admission checks = %d, want 1", checks)
	}
}

func TestBindAdmissionReleasesSlotAfterPanic(t *testing.T) {
	contract := rpc.NewRegistry()
	query := rpc.Query[rpcInput, rpcOutput](contract, "wire.admission.panic")
	provider := &authResult{principal: authPrincipal(), outcome: identity.Allow()}
	limiter := rpc.NewConcurrencyLimiter(rpc.ConcurrencyConfig{MaxInFlight: 1})
	server, err := wire.New(
		wire.WithAuthenticator("web-app", provider),
		wire.WithRegistry(contract),
		wire.WithProcedure(query, func(context.Context, rpcInput) (rpcOutput, error) { return rpcOutput{}, nil }, func(context.Context, identity.Principal) identity.Outcome { return identity.Allow() }),
		wire.WithLimits(admissionTestOperation(t, query.Name()), wire.WithConcurrency(limiter)),
	)
	if err != nil {
		t.Fatal(err)
	}
	admit, err := wire.BindAdmission(server, query)
	if err != nil {
		t.Fatal(err)
	}
	ctx, err := server.Authenticate(context.Background(), validCredential(t), "web-app")
	if err != nil {
		t.Fatal(err)
	}
	func() {
		defer func() {
			if got := recover(); got != "callback panic" {
				t.Fatalf("panic = %v, want callback panic", got)
			}
		}()
		_ = admit(ctx, func(context.Context) error { panic("callback panic") })
	}()
	if got := limiter.InFlight(); got != 0 {
		t.Fatalf("InFlight() after panic = %d, want 0", got)
	}
}

func TestBindAdmissionRejectsAfterDrain(t *testing.T) {
	contract := rpc.NewRegistry()
	query := rpc.Query[rpcInput, rpcOutput](contract, "wire.admission.draining")
	provider := &authResult{principal: authPrincipal(), outcome: identity.Allow()}
	server, err := wire.New(
		wire.WithAuthenticator("web-app", provider),
		wire.WithRegistry(contract),
		wire.WithProcedure(query, func(context.Context, rpcInput) (rpcOutput, error) { return rpcOutput{}, nil }, func(context.Context, identity.Principal) identity.Outcome { return identity.Allow() }),
	)
	if err != nil {
		t.Fatal(err)
	}
	admit, err := wire.BindAdmission(server, query)
	if err != nil {
		t.Fatal(err)
	}
	ctx, err := server.Authenticate(context.Background(), validCredential(t), "web-app")
	if err != nil {
		t.Fatal(err)
	}
	if err := server.BeginDrain(context.Background()); err != nil {
		t.Fatal(err)
	}
	called := false
	err = admit(ctx, func(context.Context) error { called = true; return nil })
	if err == nil || called {
		t.Fatalf("BindAdmission after drain = (%v, callback=%t), want rejection before callback", err, called)
	}
}

func TestBindAdmissionPropagatesCallbackError(t *testing.T) {
	contract := rpc.NewRegistry()
	query := rpc.Query[rpcInput, rpcOutput](contract, "wire.admission.error")
	provider := &authResult{principal: authPrincipal(), outcome: identity.Allow()}
	server, err := wire.New(
		wire.WithAuthenticator("web-app", provider),
		wire.WithRegistry(contract),
		wire.WithProcedure(query, func(context.Context, rpcInput) (rpcOutput, error) { return rpcOutput{}, nil }, func(context.Context, identity.Principal) identity.Outcome { return identity.Allow() }),
	)
	if err != nil {
		t.Fatal(err)
	}
	admit, err := wire.BindAdmission(server, query)
	if err != nil {
		t.Fatal(err)
	}
	ctx, err := server.Authenticate(context.Background(), validCredential(t), "web-app")
	if err != nil {
		t.Fatal(err)
	}
	want := errors.New("callback failed")
	if got := admit(ctx, func(context.Context) error { return want }); !errors.Is(got, want) {
		t.Fatalf("BindAdmission callback error = %v, want %v", got, want)
	}
}
