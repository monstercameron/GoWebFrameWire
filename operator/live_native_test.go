//go:build !js || !wasm

package operator

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/monstercameron/GoWebFrameWerks/rpc"
	"github.com/monstercameron/GoWebFrameWire/identity"
	"github.com/monstercameron/GoWebFrameWire/render"
	wire "github.com/monstercameron/GoWebFrameWire/wire"
)

func liveMonitor(t *testing.T, setup func(*Config)) *Monitor {
	t.Helper()
	op, err := identity.NewOperation("operator.read")
	if err != nil {
		t.Fatal(err)
	}
	s, err := wire.New(wire.WithAuthenticator("web-app", statusAuthenticator{principal: operatorPrincipal(), outcome: identity.Allow()}), wire.WithOperation(op, func(context.Context, identity.Principal) identity.Outcome { return identity.Allow() }))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		if err := s.Shutdown(ctx); err != nil {
			t.Error(err)
		}
	})
	cfg := statusConfig(op, operatorAccess("feed-a"))
	cfg.Interval = time.Second
	cfg.MaxSubscribers = 1
	setup(&cfg)
	m, err := New(s, cfg)
	if err != nil {
		t.Fatal(err)
	}
	return m
}

func openStatus(t *testing.T, ctx context.Context, srv *httptest.Server) *http.Response {
	t.Helper()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, srv.URL+"/watch", strings.NewReader("{}"))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer operator-secret")
	resp, err := srv.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { resp.Body.Close() })
	return resp
}

func TestTypedStatusClient(t *testing.T) {
	m := liveMonitor(t, func(*Config) {})
	stream := Stream(rpc.NewRegistry())
	mux := http.NewServeMux()
	mux.Handle("/_fw/rpc/"+stream.Name(), http.StripPrefix("/_fw/rpc", m.StreamHandler()))
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	client := rpc.NewClient(rpc.WithClientInterceptor(func(ctx context.Context, r *rpc.ClientRequest, next rpc.ClientInvoker) (*rpc.ClientResponse, error) {
		r.Headers["Authorization"] = "Bearer test"
		return next(ctx, r)
	}))
	ctx = rpc.WithClient(rpc.WithBaseURL(ctx, srv.URL), client)
	got := make(chan Snapshot, 1)
	done := make(chan rpc.StreamResult, 1)
	stop := stream.SubscribeWith(ctx, struct{}{}, func(s Snapshot) {
		select {
		case got <- s:
		case <-ctx.Done():
		}
	}, nil, rpc.SingleAttempt(), rpc.OnDone(func(r rpc.StreamResult) { done <- r }))
	defer stop()
	select {
	case s := <-got:
		if s.ApplicationID != "feed-a" || s.Subscribers != 1 {
			t.Fatalf("got %+v, want one feed-a subscription", s)
		}
	case result := <-done:
		t.Fatalf("ended before first snapshot: %+v", result)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	stop()
	select {
	case result := <-done:
		if result.Outcome != rpc.StreamCanceled {
			t.Fatalf("got %+v, want cancellation", result)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}

func TestLiveStatusRevocationAndCapacity(t *testing.T) {
	var revision atomic.Uint64
	revision.Store(1)
	m := liveMonitor(t, func(c *Config) {
		c.Revision = func(context.Context, identity.Principal) (uint64, error) { return revision.Load(), nil }
		activity, err := NewActivity(8)
		if err != nil {
			t.Fatal(err)
		}
		c.Activity = activity
		for _, tenant := range []string{"tenant-1", "tenant-2"} {
			if err := c.Activity.Record(delegatedActivityContext(t, tenant), c.Operation, ActivitySuccess); err != nil {
				t.Fatal(err)
			}
		}
	})
	srv := httptest.NewServer(m.StreamHandler())
	t.Cleanup(srv.Close)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	resp := openStatus(t, ctx, srv)
	if resp.StatusCode != 200 || !strings.Contains(resp.Header.Get("Cache-Control"), "no-store") || !strings.HasPrefix(resp.Header.Get("Content-Type"), "text/event-stream") {
		t.Fatalf("got %d %v, want private SSE", resp.StatusCode, resp.Header)
	}
	reader := bufio.NewReader(resp.Body)
	for {
		line, err := reader.ReadString('\n')
		if err != nil {
			t.Fatalf("read initial snapshot: %v", err)
		}
		if !strings.HasPrefix(line, "data:") {
			continue
		}
		if !strings.Contains(line, "subject-tenant-1") || strings.Contains(line, "tenant-2") || !strings.Contains(line, `"subscribers":1`) || strings.Contains(line, "operator-secret") {
			t.Fatalf("unexpected tenant snapshot %s", line)
		}
		break
	}
	if blocked := openStatus(t, ctx, srv); blocked.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("second subscriber got %d, want 503", blocked.StatusCode)
	}
	revision.Store(2)
	data, err := io.ReadAll(reader)
	if err != nil || strings.Contains(string(data), "tenant-1") || !strings.Contains(string(data), "stream_denied") {
		t.Fatalf("revoked stream got %q, %v", data, err)
	}
	if got := m.subscribers.Load(); got != 0 {
		t.Fatalf("retained %d subscriptions after denial", got)
	}
	if stale := openStatus(t, ctx, srv); stale.StatusCode != http.StatusUnauthorized {
		t.Fatalf("stale reconnect got %d, want 401", stale.StatusCode)
	}
}

func TestLiveRoleRemovedWithUnchangedSession(t *testing.T) {
	var removed atomic.Bool
	m := liveMonitor(t, func(c *Config) {
		c.Access = func(_ context.Context, _ identity.Principal, app string) identity.Outcome {
			if app != "feed-a" || removed.Load() {
				return identity.Deny("")
			}
			return identity.Allow()
		}
	})
	srv := httptest.NewServer(m.StreamHandler())
	t.Cleanup(srv.Close)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	resp := openStatus(t, ctx, srv)
	reader := bufio.NewReader(resp.Body)
	for {
		line, err := reader.ReadString('\n')
		if err != nil {
			t.Fatalf("read first frame: %v", err)
		}
		if strings.Contains(line, "feed-a") {
			break
		}
	}
	removed.Store(true)
	data, err := io.ReadAll(reader)
	if err != nil || strings.Contains(string(data), "feed-a") || !strings.Contains(string(data), "stream_denied") {
		t.Fatalf("got %q, %v after role removal, want only denial", data, err)
	}
	if next := openStatus(t, ctx, srv); next.StatusCode != http.StatusForbidden {
		t.Fatalf("reconnect got %d, want 403", next.StatusCode)
	}
}

func TestStatusRejectsStaleAndUnavailableRevision(t *testing.T) {
	for _, tc := range []struct {
		name     string
		revision uint64
		err      error
		want     int
	}{
		{"stale", 2, nil, 401}, {"offline", 0, errors.New("secret from provider"), 503},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := liveMonitor(t, func(c *Config) {
				c.Revision = func(context.Context, identity.Principal) (uint64, error) { return tc.revision, tc.err }
			})
			req := httptest.NewRequest("GET", "/status", nil)
			req.Header.Set("Authorization", "Bearer fixture")
			w := httptest.NewRecorder()
			m.Handler().ServeHTTP(w, req)
			if w.Code != tc.want || strings.Contains(w.Body.String(), "secret") || strings.Contains(w.Body.String(), "feed-a") {
				t.Fatalf("got %d %s, want redacted %d", w.Code, w.Body, tc.want)
			}
		})
	}
}

func TestStatusUsesRealRegistriesAndNoProcedureLabels(t *testing.T) {
	reg := rpc.NewMetricsRegistry()
	measure := reg.Middleware()(func(context.Context, *rpc.Call, any) (any, error) {
		return nil, errors.New("private diagnostic")
	})
	if _, err := measure(t.Context(), &rpc.Call{Name: "private.procedure"}, nil); err == nil {
		t.Fatal("expected failed RPC")
	}
	a, err := render.New(render.Route{Pattern: "/private-path", MaxInFlight: 1})
	if err != nil {
		t.Fatal(err)
	}
	release, err := a.Acquire(t.Context(), "/private-path")
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	m := liveMonitor(t, func(c *Config) { c.RPC = reg; c.Render = a })
	req := httptest.NewRequest(http.MethodGet, "/status", nil)
	req.Header.Set("Authorization", "Bearer test")
	rec := httptest.NewRecorder()
	m.Handler().ServeHTTP(rec, req)
	var got Snapshot
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if got.Render == nil || got.Render.Active != 1 || got.Render.Admitted != 1 || got.RPC == nil || got.RPC.Requests != 1 || got.RPC.Errors != 1 || got.RPC.InFlight != 0 || strings.Contains(rec.Body.String(), "private") {
		t.Fatalf("unexpected metrics or leaked labels: %s", rec.Body)
	}
}

func TestLiveRejectsScopeFieldsAndClosesOnDisconnect(t *testing.T) {
	m := liveMonitor(t, func(*Config) {})
	for _, body := range []string{`{"tenant":"other"}`, `null`, strings.Repeat(" ", 64) + "{}"} {
		req := httptest.NewRequest(http.MethodPost, "/watch", strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer test")
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		m.StreamHandler().ServeHTTP(rec, req)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("live body got %d, want 400", rec.Code)
		}
	}
	done := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer close(done)
		m.StreamHandler().ServeHTTP(w, r)
	}))
	t.Cleanup(srv.Close)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	resp := openStatus(t, ctx, srv)
	if resp.StatusCode != 200 {
		t.Fatalf("got %d, want 200", resp.StatusCode)
	}
	if err := resp.Body.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-done:
	case <-ctx.Done():
		t.Fatal("monitor did not stop after disconnect")
	}
	if got := m.subscribers.Load(); got != 0 {
		t.Fatalf("retained subscribers = %d, want 0", got)
	}
}
