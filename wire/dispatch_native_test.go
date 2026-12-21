//go:build !js || !wasm

package wire_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/monstercameron/GoWebFrameWerks/rpc"
	"github.com/monstercameron/GoWebFrameWire/identity"
	wire "github.com/monstercameron/GoWebFrameWire/wire"
)

func TestProtectedProcedureAdmissionAcrossBatchSSRAndLocalDispatch(t *testing.T) {
	contract := rpc.NewRegistry()
	outer := rpc.Query[int, int](contract, "wire.dispatch.outer")
	inner := rpc.Query[int, int](contract, "wire.dispatch.inner")
	mutate := rpc.Action[int, int](contract, "wire.dispatch.mutate")
	counts := map[string]int{}
	checks := map[string]int{}
	var binding *rpc.Binding
	var nestedSSRActionErr error

	server, err := wire.New(
		wire.WithAuthenticator("web-app", &authResult{principal: authPrincipal(), outcome: identity.Allow()}),
		wire.WithRegistry(contract),
		wire.WithProcedure(outer, func(ctx context.Context, n int) (int, error) {
			counts["outer"]++
			got, err := rpc.Invoke[int, int](ctx, binding, inner, n)
			if err != nil {
				return 0, err
			}
			if rpc.IsSSR(ctx) {
				_, nestedSSRActionErr = mutate.Call(ctx, n)
			}
			return got + 1, nil
		}, admission("wire.dispatch.outer", checks)),
		wire.WithProcedure(inner, func(_ context.Context, n int) (int, error) {
			counts["inner"]++
			return n + 10, nil
		}, admission("wire.dispatch.inner", checks)),
		wire.WithProcedure(mutate, func(_ context.Context, n int) (int, error) {
			counts["mutate"]++
			return n + 100, nil
		}, admission("wire.dispatch.mutate", checks)),
	)
	if err != nil {
		t.Fatal(err)
	}
	binding = server.Binding()

	t.Run("HTTP batch checks every entry and nested call", func(t *testing.T) {
		body := `[{"id":"q1","procedure":"wire.dispatch.outer","input":1},{"id":"a1","procedure":"wire.dispatch.mutate","input":2},{"id":"q2","procedure":"wire.dispatch.outer","input":3}]`
		req := httptest.NewRequest(http.MethodPost, "/_fw/batch", strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer valid")
		w := httptest.NewRecorder()
		server.Wrap(binding.BatchHandler(rpc.BatchOptions{})).ServeHTTP(w, req)
		if w.Code != http.StatusOK {
			t.Fatalf("batch status = %d, body %s, want 200", w.Code, w.Body.String())
		}
		var got []rpc.BatchResponse
		if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil {
			t.Fatalf("decode batch response: %v", err)
		}
		if len(got) != 3 {
			t.Fatalf("batch responses = %d, want 3", len(got))
		}
		for i, wantID := range []string{"q1", "a1", "q2"} {
			if got[i].ID != wantID || got[i].Status != http.StatusOK {
				t.Errorf("batch response %d = (%q, %d), want (%q, 200)", i, got[i].ID, got[i].Status, wantID)
			}
		}
		assertDispatchCounts(t, checks, counts, map[string]int{"wire.dispatch.outer": 2, "wire.dispatch.inner": 2, "wire.dispatch.mutate": 1}, map[string]int{"outer": 2, "inner": 2, "mutate": 1})
	})

	t.Run("SSR query admits outer and nested query and rejects mutations", func(t *testing.T) {
		ctx, err := server.Authenticate(context.Background(), validCredential(t), "web-app")
		if err != nil {
			t.Fatal(err)
		}
		req := httptest.NewRequest(http.MethodGet, "/", nil)
		ctx = rpc.WithSSRDispatch(ctx, binding, req)
		admit, err := wire.BindAdmission(server, mutate)
		if err != nil {
			t.Fatal(err)
		}
		if err := admit(ctx, func(context.Context) error {
			t.Fatal("SSR admission allowed action preparation")
			return nil
		}); err == nil {
			t.Fatal("SSR action admission succeeded")
		}
		got, err := outer.Call(ctx, 5)
		if err != nil || got != 16 {
			t.Fatalf("SSR outer.Call = (%d, %v), want (16, nil)", got, err)
		}
		if nestedSSRActionErr == nil {
			t.Fatal("nested SSR action call error = nil, want mutation rejection")
		}
		if _, err := rpc.Invoke[int, int](ctx, binding, mutate, 7); err == nil {
			t.Fatal("SSR local invocation allowed a mutation")
		}
		if _, err := mutate.Call(ctx, 7); err == nil {
			t.Fatal("SSR action call succeeded, want mutation rejection")
		}
		assertDispatchCounts(t, checks, counts, map[string]int{"wire.dispatch.outer": 1, "wire.dispatch.inner": 1}, map[string]int{"outer": 1, "inner": 1})
	})

	t.Run("detached context cannot retain unused adapter admission", func(t *testing.T) {
		ctx, err := server.Authenticate(context.Background(), validCredential(t), "web-app")
		if err != nil {
			t.Fatal(err)
		}
		admit, err := wire.BindAdmission(server, inner)
		if err != nil {
			t.Fatal(err)
		}
		var retained context.Context
		if err := admit(ctx, func(ctx context.Context) error {
			retained = context.WithoutCancel(ctx)
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := rpc.Invoke[int, int](retained, binding, inner, 1); err != nil {
			t.Fatal(err)
		}
		assertDispatchCounts(t, checks, counts, map[string]int{"wire.dispatch.inner": 2}, map[string]int{"inner": 1})
	})

	t.Run("local Invoke admits protected query, nested query and action", func(t *testing.T) {
		ctx, err := server.Authenticate(context.Background(), validCredential(t), "web-app")
		if err != nil {
			t.Fatal(err)
		}
		got, err := rpc.Invoke[int, int](ctx, binding, outer, 8)
		if err != nil || got != 19 {
			t.Fatalf("local outer Invoke = (%d, %v), want (19, nil)", got, err)
		}
		got, err = rpc.Invoke[int, int](ctx, binding, mutate, 9)
		if err != nil || got != 109 {
			t.Fatalf("local action Invoke = (%d, %v), want (109, nil)", got, err)
		}
		assertDispatchCounts(t, checks, counts, map[string]int{"wire.dispatch.outer": 1, "wire.dispatch.inner": 1, "wire.dispatch.mutate": 1}, map[string]int{"outer": 1, "inner": 1, "mutate": 1})
	})
}

func admission(name string, checks map[string]int) func(context.Context, identity.Principal) identity.Outcome {
	return func(context.Context, identity.Principal) identity.Outcome {
		checks[name]++
		return identity.Allow()
	}
}

func assertDispatchCounts(t *testing.T, checks, calls, wantChecks, wantCalls map[string]int) {
	t.Helper()
	if len(checks) != len(wantChecks) {
		t.Fatalf("admission counts = %v, want %v", checks, wantChecks)
	}
	for name, want := range wantChecks {
		if got := checks[name]; got != want {
			t.Errorf("admission %q calls = %d, want %d", name, got, want)
		}
	}
	if len(calls) != len(wantCalls) {
		t.Fatalf("handler counts = %v, want %v", calls, wantCalls)
	}
	for name, want := range wantCalls {
		if got := calls[name]; got != want {
			t.Errorf("handler %q calls = %d, want %d", name, got, want)
		}
	}
	clear(checks)
	clear(calls)
}
