//go:build !js || !wasm

package wire_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/monstercameron/GoWebFrameWerks/rpc"
	"github.com/monstercameron/GoWebFrameWire/identity"
	wire "github.com/monstercameron/GoWebFrameWire/wire"
)

type accessPost struct {
	tenant   string
	owner    string
	revision uint64
}

type accessPostPolicy struct {
	calls int
}

func (p *accessPostPolicy) Authorize(_ context.Context, caller identity.Principal, op identity.Operation, resource identity.Resource[accessPost]) identity.Outcome {
	p.calls++
	if caller.Tenant != resource.Tenant || caller.Subject != resource.Value.owner || resource.Value.tenant != resource.Tenant || resource.Value.revision != 7 {
		return identity.Deny("")
	}
	switch op.Name() {
	case "posts.read", "posts.edit", "posts.delete":
		return identity.Allow()
	default:
		return identity.Deny("")
	}
}

func TestPostPolicyAcrossRPCMuxAndWorker(t *testing.T) {
	contract := rpc.NewRegistry()
	read := rpc.Query[accessPost, string](contract, "posts.read")
	edit := rpc.Action[accessPost, string](contract, "posts.edit")
	remove := rpc.Action[accessPost, string](contract, "posts.delete")
	policy := &accessPostPolicy{}
	service := authPrincipal()
	service.Subject = "worker-1"
	service.Scopes = []string{"posts:read", "posts:edit", "posts:delete"}
	provider := &authResult{principal: service, outcome: identity.Allow()}
	check := func(context.Context, identity.Principal) identity.Outcome { return identity.Allow() }
	effects := 0
	handler := func(op string) func(context.Context, accessPost) (string, error) {
		return func(ctx context.Context, post accessPost) (string, error) {
			if err := identity.Require(ctx, mustOperation(t, op), identity.Resource[accessPost]{Tenant: post.tenant, Value: post}, policy); err != nil {
				return "", err
			}
			if op != "posts.read" {
				effects++
			}
			return op, nil
		}
	}
	server, err := wire.New(
		wire.WithAuthenticator("web-app", provider),
		wire.WithRegistry(contract),
		wire.WithProcedure(read, handler("posts.read"), check),
		wire.WithProcedure(edit, handler("posts.edit"), check),
		wire.WithProcedure(remove, handler("posts.delete"), check),
	)
	if err != nil {
		t.Fatal(err)
	}
	worker, err := server.Authenticate(context.Background(), validCredential(t), "web-app")
	if err != nil {
		t.Fatal(err)
	}
	post := accessPost{tenant: "tenant-1", owner: service.Subject, revision: 7}
	for _, tc := range []struct {
		name string
		call func() error
	}{
		{name: "read RPC", call: func() error {
			_, err := rpc.Invoke[accessPost, string](worker, server.Binding(), read, post)
			return err
		}},
		{name: "edit RPC", call: func() error {
			_, err := rpc.Invoke[accessPost, string](worker, server.Binding(), edit, post)
			return err
		}},
		{name: "delete RPC", call: func() error {
			_, err := rpc.Invoke[accessPost, string](worker, server.Binding(), remove, post)
			return err
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.call(); err != nil {
				t.Fatalf("call error = %v, want allow", err)
			}
		})
	}

	mux := http.NewServeMux()
	for _, name := range []string{"posts.read", "posts.edit", "posts.delete"} {
		op := mustOperation(t, name)
		route, err := server.Protect(op, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if err := identity.Require(r.Context(), op, identity.Resource[accessPost]{Tenant: post.tenant, Value: post}, policy); err != nil {
				http.Error(w, "access denied", http.StatusForbidden)
				return
			}
			if name != "posts.read" {
				effects++
			}
			w.WriteHeader(http.StatusNoContent)
		}))
		if err != nil {
			t.Fatal(err)
		}
		mux.Handle("/"+name, route)
	}
	for _, name := range []string{"posts.read", "posts.edit", "posts.delete"} {
		req := httptest.NewRequest(http.MethodPost, "/"+name, nil)
		req.Header.Set("Authorization", "Bearer worker")
		rec := httptest.NewRecorder()
		server.Wrap(mux).ServeHTTP(rec, req)
		if rec.Code != http.StatusNoContent || rec.Header().Get("Cache-Control") != "private, no-store" {
			t.Fatalf("ServeMux %s status/cache = %d/%q, want 204/private, no-store", name, rec.Code, rec.Header().Get("Cache-Control"))
		}
	}
	if policy.calls != 6 || effects != 4 {
		t.Fatalf("shared Post policy calls/effects = %d/%d, want six checks and four writes", policy.calls, effects)
	}

	for _, tc := range []struct {
		name string
		post accessPost
	}{
		{name: "foreign tenant", post: accessPost{tenant: "tenant-2", owner: service.Subject, revision: 7}},
		{name: "forged owner", post: accessPost{tenant: "tenant-1", owner: "other-user", revision: 7}},
		{name: "stale revision", post: accessPost{tenant: "tenant-1", owner: service.Subject, revision: 6}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := rpc.Invoke[accessPost, string](worker, server.Binding(), edit, tc.post); err == nil {
				t.Fatal("protected RPC succeeded, want policy denial")
			}
		})
	}
	if effects != 4 {
		t.Fatalf("effects after denied tenant/owner/revision checks = %d, want 4", effects)
	}
}

func mustOperation(t *testing.T, name string) identity.Operation {
	t.Helper()
	op, err := identity.NewOperation(name)
	if err != nil {
		t.Fatal(err)
	}
	return op
}
