//go:build !js || !wasm

package wire_test

import (
	"context"
	"testing"

	"github.com/monstercameron/GoWebFrameWerks/rpc"
	"github.com/monstercameron/GoWebFrameWire/identity"
	wire "github.com/monstercameron/GoWebFrameWire/wire"
)

type rpcInput struct{ Value string }
type rpcOutput struct{ Value string }

func TestServerBindingsDispatchSharedProcedureIndependently(t *testing.T) {
	contract := rpc.NewRegistry()
	query := rpc.Query[rpcInput, rpcOutput](contract, "wire.feed.load")
	firstAdmission := &admissionResult{outcome: identity.Allow()}
	secondAdmission := &admissionResult{outcome: identity.Allow()}
	provider := &authResult{principal: authPrincipal(), outcome: identity.Allow()}

	first, err := wire.New(
		wire.WithAuthenticator("web-app", provider),
		wire.WithRegistry(contract),
		wire.WithProcedure(query, func(_ context.Context, in rpcInput) (rpcOutput, error) {
			return rpcOutput{Value: "first:" + in.Value}, nil
		}, firstAdmission.check),
	)
	if err != nil {
		t.Fatal(err)
	}
	second, err := wire.New(
		wire.WithAuthenticator("web-app", provider),
		wire.WithRegistry(contract),
		wire.WithProcedure(query, func(_ context.Context, in rpcInput) (rpcOutput, error) {
			return rpcOutput{Value: "second:" + in.Value}, nil
		}, secondAdmission.check),
	)
	if err != nil {
		t.Fatal(err)
	}

	firstCtx, err := first.Authenticate(context.Background(), validCredential(t), "web-app")
	if err != nil {
		t.Fatal(err)
	}
	secondCtx, err := second.Authenticate(context.Background(), validCredential(t), "web-app")
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name string
		reg  rpc.Registrar
		ctx  context.Context
		want string
	}{
		{name: "first server", reg: first.Binding(), ctx: firstCtx, want: "first:x"},
		{name: "second server", reg: second.Binding(), ctx: secondCtx, want: "second:x"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := rpc.Invoke[rpcInput, rpcOutput](tc.ctx, tc.reg, query, rpcInput{Value: "x"})
			if err != nil || got.Value != tc.want {
				t.Fatalf("Invoke got (%q, %v), want (%q, nil)", got.Value, err, tc.want)
			}
		})
	}
	if firstAdmission.called != 1 || firstAdmission.user.Subject != "user-1" {
		t.Fatalf("first admission calls/principal = %d/%q, want 1/user-1", firstAdmission.called, firstAdmission.user.Subject)
	}
	if secondAdmission.called != 1 || secondAdmission.user.Subject != "user-1" {
		t.Fatalf("second admission calls/principal = %d/%q, want 1/user-1", secondAdmission.called, secondAdmission.user.Subject)
	}
}

func TestProtectedProcedureRejectsContextFromAnotherServer(t *testing.T) {
	contract := rpc.NewRegistry()
	query := rpc.Query[rpcInput, rpcOutput](contract, "wire.feed.private")
	provider := &authResult{principal: authPrincipal(), outcome: identity.Allow()}
	first, err := wire.New(
		wire.WithAuthenticator("web-app", provider),
		wire.WithRegistry(contract),
		wire.WithProcedure(query, func(_ context.Context, in rpcInput) (rpcOutput, error) {
			return rpcOutput{Value: "first:" + in.Value}, nil
		}, func(context.Context, identity.Principal) identity.Outcome { return identity.Allow() }),
	)
	if err != nil {
		t.Fatal(err)
	}
	secondCalls := 0
	second, err := wire.New(
		wire.WithAuthenticator("web-app", provider),
		wire.WithRegistry(contract),
		wire.WithProcedure(query, func(_ context.Context, in rpcInput) (rpcOutput, error) {
			secondCalls++
			return rpcOutput{Value: "second:" + in.Value}, nil
		}, func(context.Context, identity.Principal) identity.Outcome { return identity.Allow() }),
	)
	if err != nil {
		t.Fatal(err)
	}
	foreignCtx, err := first.Authenticate(context.Background(), validCredential(t), "web-app")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := rpc.Invoke[rpcInput, rpcOutput](foreignCtx, second.Binding(), query, rpcInput{Value: "x"}); err == nil {
		t.Fatal("Invoke with another server's verified context succeeded")
	}
	if secondCalls != 0 {
		t.Fatalf("second handler calls = %d, want 0", secondCalls)
	}
}

func TestPublicProcedureStripsVerifiedPrincipal(t *testing.T) {
	contract := rpc.NewRegistry()
	query := rpc.Query[rpcInput, rpcOutput](contract, "wire.feed.public")
	provider := &authResult{principal: authPrincipal(), outcome: identity.Allow()}
	var sawPrincipal bool
	server, err := wire.New(
		wire.WithAuthenticator("web-app", provider),
		wire.WithRegistry(contract),
		wire.WithPublicProcedure(query, func(ctx context.Context, in rpcInput) (rpcOutput, error) {
			_, sawPrincipal = identity.From(ctx)
			return rpcOutput{Value: "public:" + in.Value}, nil
		}),
	)
	if err != nil {
		t.Fatal(err)
	}
	ctx, err := server.Authenticate(context.Background(), validCredential(t), "web-app")
	if err != nil {
		t.Fatal(err)
	}
	got, err := rpc.Invoke[rpcInput, rpcOutput](ctx, server.Binding(), query, rpcInput{Value: "x"})
	if err != nil || got.Value != "public:x" {
		t.Fatalf("Invoke got (%q, %v), want (public:x, nil)", got.Value, err)
	}
	if sawPrincipal {
		t.Fatal("public handler received a principal from the caller context")
	}
}

func TestRPCConfigurationRejectsInvalidProcedureRegistrations(t *testing.T) {
	contract := rpc.NewRegistry()
	query := rpc.Query[rpcInput, rpcOutput](contract, "wire.feed.query")
	foreignContract := rpc.NewRegistry()
	foreign := rpc.Query[rpcInput, rpcOutput](foreignContract, "wire.feed.foreign")
	cacheable := rpc.Query[rpcInput, rpcOutput](contract, "wire.feed.cacheable", rpc.PublicCacheable())
	provider := &authResult{principal: authPrincipal(), outcome: identity.Allow()}
	admit := func(context.Context, identity.Principal) identity.Outcome { return identity.Allow() }
	handler := func(context.Context, rpcInput) (rpcOutput, error) { return rpcOutput{}, nil }

	tests := []struct {
		name string
		opts []wire.Option
	}{
		{
			name: "missing protected handler",
			opts: []wire.Option{wire.WithRegistry(contract), wire.WithProcedure(query, nil, admit)},
		},
		{
			name: "missing public handler",
			opts: []wire.Option{wire.WithRegistry(contract), wire.WithPublicProcedure(query, nil)},
		},
		{
			name: "foreign procedure",
			opts: []wire.Option{wire.WithRegistry(contract), wire.WithPublicProcedure(foreign, handler)},
		},
		{
			name: "duplicate protected procedure",
			opts: []wire.Option{
				wire.WithAuthenticator("web-app", provider),
				wire.WithRegistry(contract),
				wire.WithProcedure(query, handler, admit),
				wire.WithProcedure(query, handler, admit),
			},
		},
		{
			name: "protected and public duplicate",
			opts: []wire.Option{
				wire.WithAuthenticator("web-app", provider),
				wire.WithRegistry(contract),
				wire.WithProcedure(query, handler, admit),
				wire.WithPublicProcedure(query, handler),
			},
		},
		{
			name: "cacheable protected procedure",
			opts: []wire.Option{
				wire.WithAuthenticator("web-app", provider),
				wire.WithRegistry(contract),
				wire.WithProcedure(cacheable, handler, admit),
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if server, err := wire.New(tc.opts...); err == nil {
				t.Fatalf("New got server %v, want configuration error", server)
			}
		})
	}
}

func TestFailedRPCConfigurationCanRetryWithSameContract(t *testing.T) {
	contract := rpc.NewRegistry()
	query := rpc.Query[rpcInput, rpcOutput](contract, "wire.feed.retry")
	provider := &authResult{principal: authPrincipal(), outcome: identity.Allow()}
	admit := func(context.Context, identity.Principal) identity.Outcome { return identity.Allow() }
	if _, err := wire.New(
		wire.WithAuthenticator("web-app", provider),
		wire.WithRegistry(contract),
		wire.WithProcedure(query, nil, admit),
	); err == nil {
		t.Fatal("New with a missing handler succeeded")
	}
	server, err := wire.New(
		wire.WithRegistry(contract),
		wire.WithPublicProcedure(query, func(_ context.Context, in rpcInput) (rpcOutput, error) {
			return rpcOutput{Value: "retry:" + in.Value}, nil
		}),
	)
	if err != nil {
		t.Fatalf("New after rejected configuration returned error: %v", err)
	}
	got, err := rpc.Invoke[rpcInput, rpcOutput](context.Background(), server.Binding(), query, rpcInput{Value: "x"})
	if err != nil || got.Value != "retry:x" {
		t.Fatalf("Invoke after retry got (%q, %v), want (retry:x, nil)", got.Value, err)
	}
}
