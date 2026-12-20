//go:build !js || !wasm

package rollout

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/monstercameron/GoWebFrameWerks/app"
	"github.com/monstercameron/GoWebFrameWerks/rpc/grpcws"
)

func TestWindowPolicyCurrentToleranceExpiryAndRollback(t *testing.T) {
	graceEndsAt := time.Date(2026, time.December, 21, 12, 0, 0, 0, time.UTC)
	now := newTestClock(graceEndsAt.Add(-time.Second))
	window, err := New("build-b", graceEndsAt, "build-a")
	if err != nil {
		t.Fatal(err)
	}
	policy := window.TunnelPolicy(now.Time)

	tests := []struct {
		name    string
		build   string
		retired bool
	}{
		{name: "current", build: "build-b"},
		{name: "tolerated", build: "build-a"},
		{name: "legacy missing build"},
		{name: "unknown build", build: "build-old", retired: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			current, retired := policy(context.Background(), test.build)
			if current != "build-b" || retired != test.retired {
				t.Fatalf("policy(%q) = (%q, %v), want (%q, %v)", test.build, current, retired, "build-b", test.retired)
			}
		})
	}

	now.Set(graceEndsAt)
	for _, build := range []string{"build-a", "build-old", ""} {
		if _, retired := policy(context.Background(), build); !retired {
			t.Errorf("policy(%q) after grace = retired false, want true", build)
		}
	}
	if _, retired := policy(context.Background(), "build-b"); retired {
		t.Fatal("current build retired after grace")
	}

	rollback, err := New("build-a", graceEndsAt.Add(time.Hour), "build-b")
	if err != nil {
		t.Fatal(err)
	}
	if current, retired := rollback.TunnelPolicy(now.Time)(context.Background(), "build-b"); current != "build-a" || retired {
		t.Fatalf("rollback policy(build-b) = (%q, %v), want (build-a, false)", current, retired)
	}
	rollbackServer := grpcws.NewServer(grpcws.WithBuildPolicy(rollback.TunnelPolicy(now.Time)))
	grpcws.RegisterUnary(rollbackServer, "/rollout.Service/Read", grpcws.StringCodec{}, grpcws.StringCodec{}, func(_ context.Context, input string) (string, error) {
		return "rollback:" + input, nil
	})
	ts, wsURL := startTunnelServer(t, rollbackServer)
	t.Cleanup(ts.Close)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	client, err := grpcws.Dial(ctx, wsURL, grpcws.WithBuildVersion("build-b"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	if got, err := grpcws.Unary(ctx, client, "/rollout.Service/Read", "ok", grpcws.StringCodec{}, grpcws.StringCodec{}); err != nil || got != "rollback:ok" {
		t.Fatalf("rollback call = (%q, %v), want (rollback:ok, nil)", got, err)
	}
}

func TestWindowHTTPRouteHasFiniteGraceAndKeepsWerks426(t *testing.T) {
	graceEndsAt := time.Date(2026, time.December, 21, 12, 0, 0, 0, time.UTC)
	now := newTestClock(graceEndsAt.Add(-time.Second))
	window, err := New("build-b", graceEndsAt, "build-a")
	if err != nil {
		t.Fatal(err)
	}
	wrapped, err := window.Wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/write" {
			http.NotFound(w, r)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}), now.Time)
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	mux.Handle("/v1/write", wrapped)
	mux.HandleFunc("/api/fail", func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "not ready", http.StatusPreconditionFailed)
	})
	ts := httptest.NewServer(mux)
	t.Cleanup(ts.Close)

	for _, build := range []string{"build-b", "build-a", ""} {
		req, err := http.NewRequest(http.MethodPost, ts.URL+"/v1/write", nil)
		if err != nil {
			t.Fatal(err)
		}
		if build != "" {
			req.Header.Set("X-FW-Build", build)
		}
		resp, err := ts.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusNoContent {
			t.Errorf("HTTP build %q before grace status = %d, want %d", build, resp.StatusCode, http.StatusNoContent)
		}
	}

	now.Set(graceEndsAt)
	for _, build := range []string{"build-a", ""} {
		req, err := http.NewRequest(http.MethodPost, ts.URL+"/v1/write", nil)
		if err != nil {
			t.Fatal(err)
		}
		if build != "" {
			req.Header.Set("X-FW-Build", build)
		}
		resp, err := ts.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		if resp.StatusCode != http.StatusUpgradeRequired || resp.Header.Get("X-FW-Build") != "build-b" || resp.Header.Get("X-FW-Reload-Max") != "1" || resp.Header.Get("Retry-After") != "1" || resp.Header.Get("Cache-Control") != "no-store" {
			t.Fatalf("expired HTTP build %q response = (status %d, headers %v), want Werks 426 headers", build, resp.StatusCode, resp.Header)
		}
		_ = resp.Body.Close()
	}

	ordinary, err := http.Get(ts.URL + "/api/fail")
	if err != nil {
		t.Fatal(err)
	}
	_ = ordinary.Body.Close()
	if ordinary.StatusCode != http.StatusPreconditionFailed || ordinary.Header.Get("X-FW-Reload-Max") != "" {
		t.Fatalf("ordinary HTTP precondition = (status %d, reload max %q), want (412, empty)", ordinary.StatusCode, ordinary.Header.Get("X-FW-Reload-Max"))
	}
}

func TestWindowUsesWerksTunnelHooksAndOrdinaryPreconditionsStayOrdinary(t *testing.T) {
	graceEndsAt := time.Date(2026, time.December, 21, 12, 0, 0, 0, time.UTC)
	now := newTestClock(graceEndsAt.Add(-time.Second))
	window, err := New("build-b", graceEndsAt, "build-a")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpcws.NewServer(grpcws.WithBuildPolicy(window.TunnelPolicy(now.Time)))
	var writes atomic.Int32
	grpcws.RegisterUnary(srv, "/rollout.Service/Write", grpcws.StringCodec{}, grpcws.StringCodec{}, func(_ context.Context, input string) (string, error) {
		writes.Add(1)
		if input == "ordinary-failure" {
			return "", grpcws.NewStatus(grpcws.FailedPrecondition, "not ready")
		}
		return "accepted:" + input, nil
	})
	ts, wsURL := startTunnelServer(t, srv)
	t.Cleanup(ts.Close)

	for _, test := range []struct {
		name  string
		build string
	}{
		{name: "current", build: "build-b"},
		{name: "tolerated", build: "build-a"},
		{name: "legacy missing build"},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			var options []grpcws.ClientOption
			if test.build != "" {
				options = append(options, grpcws.WithBuildVersion(test.build))
			}
			client, err := grpcws.Dial(ctx, wsURL, options...)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = client.Close() })
			got, err := grpcws.Unary(ctx, client, "/rollout.Service/Write", test.name, grpcws.StringCodec{}, grpcws.StringCodec{})
			if err != nil || got != "accepted:"+test.name {
				t.Fatalf("Unary() = (%q, %v), want accepted result", got, err)
			}
		})
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	ordinaryClient, err := grpcws.Dial(ctx, wsURL, grpcws.WithBuildVersion("build-b"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ordinaryClient.Close() })
	beforeOrdinary := writes.Load()
	_, err = grpcws.Unary(ctx, ordinaryClient, "/rollout.Service/Write", "ordinary-failure", grpcws.StringCodec{}, grpcws.StringCodec{})
	var status *grpcws.Status
	if !errors.As(err, &status) || status.Code != grpcws.FailedPrecondition {
		t.Fatalf("ordinary FailedPrecondition error = %v, want Werks FailedPrecondition status", err)
	}
	if errors.As(err, new(*grpcws.ReloadRequiredError)) {
		t.Fatalf("ordinary FailedPrecondition error = %v, unexpectedly requires reload", err)
	}
	if got := writes.Load(); got != beforeOrdinary+1 {
		t.Fatalf("ordinary precondition ran handler %d times, want once", got-beforeOrdinary)
	}

	client, err := grpcws.Dial(ctx, wsURL, grpcws.WithBuildVersion("build-a"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = client.Close() }()
	if _, err := grpcws.Unary(ctx, client, "/rollout.Service/Write", "grace", grpcws.StringCodec{}, grpcws.StringCodec{}); err != nil {
		t.Fatal(err)
	}
	now.Set(graceEndsAt)
	_, err = grpcws.Unary(ctx, client, "/rollout.Service/Write", "must-not-run", grpcws.StringCodec{}, grpcws.StringCodec{})
	var reloadErr *grpcws.ReloadRequiredError
	if !errors.As(err, &reloadErr) || reloadErr.ServerBuild != "build-b" {
		t.Fatalf("expired call error = %v, want Werks ReloadRequiredError for build-b", err)
	}
	if got := writes.Load(); got != beforeOrdinary+2 {
		t.Fatalf("retired build changed writes; handler count = %d, want %d", got, beforeOrdinary+1)
	}
}

func startTunnelServer(t *testing.T, srv *grpcws.Server) (*httptest.Server, string) {
	t.Helper()
	mux := http.NewServeMux()
	mux.Handle("/_fw/grpc-ws", srv)
	ts := httptest.NewServer(mux)
	wsURL := "ws" + ts.URL[len("http"):] + "/_fw/grpc-ws"
	return ts, wsURL
}

type testClock struct {
	nanos atomic.Int64
}

func newTestClock(at time.Time) *testClock {
	clock := &testClock{}
	clock.Set(at)
	return clock
}

func (c *testClock) Set(at time.Time) {
	c.nanos.Store(at.UnixNano())
}

func (c *testClock) Time() time.Time {
	return time.Unix(0, c.nanos.Load())
}

func TestRetiredResponseMatchesWerks(t *testing.T) {
	w, err := New("build-b", time.Time{})
	if err != nil {
		t.Fatal(err)
	}
	unexpected := http.HandlerFunc(func(http.ResponseWriter, *http.Request) { t.Fatal("retired write reached handler") })
	h, err := w.Wrap(unexpected, nil)
	if err != nil {
		t.Fatal(err)
	}
	reference := app.NewServer("", unexpected, app.WithBuildVersion("build-b"))
	req := httptest.NewRequest(http.MethodPost, "/api/write", nil)
	req.Header.Set("X-FW-Build", "build-a")
	got, want := httptest.NewRecorder(), httptest.NewRecorder()
	reference.Handler.ServeHTTP(want, req.Clone(t.Context()))
	h.ServeHTTP(got, req)
	if got.Code != http.StatusUpgradeRequired || got.Body.String() != want.Body.String() {
		t.Fatalf("retirement = %d %q, want 426 %q", got.Code, got.Body.String(), want.Body.String())
	}
	for _, k := range []string{"Content-Type", "Cache-Control", "X-FW-Build", "X-FW-Reload-Max", "Retry-After"} {
		if got.Header().Get(k) != want.Header().Get(k) {
			t.Errorf("%s=%q, want %q", k, got.Header().Get(k), want.Header().Get(k))
		}
	}
	req.Header.Add("X-FW-Build", "build-b")
	got = httptest.NewRecorder()
	h.ServeHTTP(got, req)
	if got.Code != http.StatusBadRequest {
		t.Errorf("ambiguous build status=%d", got.Code)
	}
}

func TestNewRejectsInvalidCurrentBuild(t *testing.T) {
	for _, build := range []string{"", "  ", "build\nold", "build\x7f"} {
		if _, err := New(build, time.Time{}); !errors.Is(err, ErrInvalidCurrentBuild) {
			t.Errorf("New(%q) error = %v, want ErrInvalidCurrentBuild", build, err)
		}
	}
}
