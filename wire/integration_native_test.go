//go:build !js || !wasm

package wire_test

import (
	"bytes"
	"context"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/monstercameron/GoWebFrameWerks/app"
	"github.com/monstercameron/GoWebFrameWerks/rpc"
	"github.com/monstercameron/GoWebFrameWire/identity"
	wire "github.com/monstercameron/GoWebFrameWire/wire"
)

func TestBoundHTTPDispatch(t *testing.T) {
	contract := rpc.NewRegistry()
	query := rpc.Query[int, int](contract, "feed.size")
	calls := 0
	s, err := wire.New(wire.WithRegistry(contract),
		wire.WithAuthenticator("web-app", &authResult{principal: authPrincipal(), outcome: identity.Allow()}),
		wire.WithProcedure(query, func(ctx context.Context, n int) (int, error) {
			calls++
			return n + 1, nil
		}, func(context.Context, identity.Principal) identity.Outcome { return identity.Allow() }))
	if err != nil {
		t.Fatal(err)
	}
	h := s.Wrap(s.Binding().HTTPHandler())
	for _, tc := range []struct {
		header, value, origin string
		status                int
	}{
		{"", "", "", 401},
		{"Cookie", "sid=fixture", "", 403},
		{"Cookie", "sid=fixture", "https://example.test", 200},
		{"Authorization", "Bearer fixture", "", 200},
	} {
		r := httptest.NewRequest("POST", "https://example.test/_fw/rpc/feed.size", strings.NewReader("41"))
		r.Header.Set("Content-Type", "application/json")
		if tc.header != "" {
			r.Header.Set(tc.header, tc.value)
		}
		if tc.origin != "" {
			r.Header.Set("Origin", tc.origin)
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != tc.status || (tc.status == 200 && !strings.Contains(w.Body.String(), "42")) {
			t.Errorf("%s origin=%q got %d %q, want %d", tc.header, tc.origin, w.Code, w.Body.String(), tc.status)
		}
	}
	if calls != 2 {
		t.Errorf("handler calls = %d, want 2", calls)
	}
}

func TestRouteInvokesBoundProcedureOnce(t *testing.T) {
	contract := rpc.NewRegistry()
	q := rpc.Query[int, int](contract, "feed.read")
	op, err := identity.NewOperation(q.Name())
	if err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	var calls, checks int
	quota := new(streamQuota)
	handler := func(ctx context.Context, n int) (int, error) {
		if _, ok := identity.From(ctx); !ok {
			t.Error("handler lost verified user")
		}
		if _, ok := ctx.Deadline(); !ok {
			t.Error("handler lost deadline")
		}
		calls++
		return n + 1, nil
	}
	limiter := rpc.NewConcurrencyLimiter(rpc.ConcurrencyConfig{MaxInFlight: 1})
	server, err := wire.New(
		wire.WithRegistry(contract),
		wire.WithLogger(slog.New(slog.NewJSONHandler(&out, nil))),
		wire.WithAuthenticator("web-app", &authResult{principal: authPrincipal(), outcome: identity.Allow()}),
		wire.WithProcedure(q, handler, func(context.Context, identity.Principal) identity.Outcome { checks++; return identity.Allow() }),
		wire.WithLimits(op, wire.WithConcurrency(limiter), wire.WithTimeout(time.Minute), wire.WithQuota(wire.PerSubject, quota)),
	)
	if err != nil {
		t.Fatal(err)
	}
	route, err := server.Protect(op, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id := app.RequestIDFromContext(r.Context())
		if id == "" || id == "untrusted" || r.Header.Get(app.HeaderFWRequestID) != id {
			t.Errorf("unexpected request ID %q", id)
		}
		got, err := rpc.Invoke[int, int](r.Context(), server.Binding(), q, 41)
		if err != nil || got != 42 {
			t.Errorf("invoke got %d, %v, want 42, nil", got, err)
		}
		w.Header().Set("Cache-Control", "public, max-age=600")
		w.WriteHeader(http.StatusNoContent)
	}))
	if err != nil {
		t.Fatal(err)
	}
	w := httptest.NewRecorder()
	r := httptest.NewRequest("GET", "/feed?secret=hidden", nil)
	r.Header.Set(app.HeaderFWRequestID, "untrusted")
	r.Header.Set("Authorization", "Bearer private-token")
	server.Wrap(route).ServeHTTP(w, r)
	if err := server.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	if got := quota.calls.Load(); got != 1 {
		t.Errorf("HTTP to RPC quota debits = %d, want 1", got)
	}
	if checks != 1 || calls != 1 || limiter.InFlight() != 0 || w.Code != http.StatusNoContent {
		t.Fatalf("got checks=%d calls=%d pending=%d code=%d", checks, calls, limiter.InFlight(), w.Code)
	}
	if got := w.Result().Header.Get("Cache-Control"); got != "private, no-store" {
		t.Fatalf("personalized Cache-Control = %q", got)
	}
	id := w.Result().Header.Get(app.HeaderFWRequestID)
	if id == "" || !strings.Contains(out.String(), id) || strings.Contains(out.String(), "hidden") || strings.Contains(out.String(), "private-token") {
		t.Error("completion log lost its request ID or exposed credential material")
	}
}
