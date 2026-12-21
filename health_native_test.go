//go:build !js || !wasm

package wire

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/monstercameron/GoWebFrameWerks/app"
)

func TestHealthOptionsUseWerksProbesAndStatus(t *testing.T) {
	var optionalFails atomic.Bool
	server, err := New(
		WithRequiredCheck("database", func(context.Context) error { return nil }),
		WithOptionalCheck("cache", func(context.Context) error {
			if optionalFails.Load() {
				return errors.New("private provider detail")
			}
			return nil
		}),
	)
	if err != nil {
		t.Fatal(err)
	}
	handler := app.New(nil).Handler(append([]app.HandlerOption{app.WithHealthChecks("/live", "/ready")}, server.HealthOptions()...)...)
	probe := func(path string) *httptest.ResponseRecorder {
		t.Helper()
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, httptest.NewRequest(http.MethodGet, path, nil))
		return w
	}
	if got := probe("/ready").Code; got != http.StatusOK {
		t.Fatalf("initial readiness got %v, want %v", got, http.StatusOK)
	}
	if status := server.Status(); !status.Ready || status.Degraded || status.ObservedAt.IsZero() || status.Checks != 2 || status.UnhealthyChecks != 0 {
		t.Fatalf("initial status got %+v, want fresh and ready", status)
	}
	optionalFails.Store(true)
	handler = app.New(nil).Handler(append([]app.HandlerOption{app.WithHealthChecks("/live", "/ready")}, server.HealthOptions()...)...)
	if got := probe("/ready").Code; got != http.StatusOK {
		t.Fatalf("optional failure readiness got %v, want %v", got, http.StatusOK)
	}
	if status := server.Status(); !status.Ready || !status.Degraded || status.UnhealthyChecks != 1 {
		t.Fatalf("optional failure status got %+v, want ready and degraded", status)
	}
	if got := probe("/live").Code; got != http.StatusOK {
		t.Fatalf("liveness got %v, want %v", got, http.StatusOK)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	entered := make(chan struct{})
	finished := make(chan struct{})
	wrapped := server.Wrap(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		close(entered)
		<-ctx.Done()
		close(finished)
	}))
	go wrapped.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/", nil))
	<-entered
	if got := server.Status().ActiveStreams; got != 1 {
		t.Fatalf("active requests got %v, want 1", got)
	}
	cancel()
	<-finished
}

func TestHealthCheckOptionsValidateDuringNew(t *testing.T) {
	check := func(context.Context) error { return nil }
	for _, tc := range []struct {
		name string
		opts []Option
	}{
		{name: "empty name", opts: []Option{WithRequiredCheck("", check)}},
		{name: "nil check", opts: []Option{WithOptionalCheck("cache", nil)}},
		{name: "duplicate name", opts: []Option{WithRequiredCheck("store", check), WithOptionalCheck("store", check)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := New(tc.opts...); err == nil {
				t.Fatal("New() error = nil, want validation error")
			}
		})
	}
	if _, err := New(); err != nil {
		t.Fatalf("zero-option New() error = %v, want nil", err)
	}
}

func TestStatusRequiresFreshRequiredCheckSnapshot(t *testing.T) {
	server, err := New(WithRequiredCheck("database", func(context.Context) error { return nil }))
	if err != nil {
		t.Fatal(err)
	}
	if status := server.Status(); status.Ready {
		t.Fatalf("status before readiness observation got %+v, want unready", status)
	}
	server.health.observe(app.ReadinessSnapshot{Results: []app.ReadinessResult{{Name: "database", Required: true, Ready: true, CheckedAt: time.Now()}}})
	if status := server.Status(); !status.Ready {
		t.Fatalf("fresh status got %+v, want ready", status)
	}
	server.health.observe(app.ReadinessSnapshot{Results: []app.ReadinessResult{{Name: "database", Required: true, Ready: true, CheckedAt: time.Now().Add(-2 * time.Second)}}})
	if status := server.Status(); status.Ready {
		t.Fatalf("stale status got %+v, want unready", status)
	}
}

func TestHealthOptionsWithdrawReadinessDuringDrain(t *testing.T) {
	server, err := New()
	if err != nil {
		t.Fatal(err)
	}
	opts := append([]app.HandlerOption{app.WithHealthChecks("/live", "/ready")}, server.HealthOptions()...)
	handler := app.New(nil).Handler(opts...)
	if err := server.BeginDrain(context.Background()); err != nil {
		t.Fatalf("BeginDrain() error = %v, want nil", err)
	}
	for _, tc := range []struct {
		path string
		want int
	}{
		{path: "/ready", want: http.StatusServiceUnavailable},
		{path: "/live", want: http.StatusOK},
	} {
		t.Run(tc.path, func(t *testing.T) {
			w := httptest.NewRecorder()
			handler.ServeHTTP(w, httptest.NewRequest(http.MethodGet, tc.path, nil))
			if got := w.Code; got != tc.want {
				t.Fatalf("probe status got %v, want %v", got, tc.want)
			}
		})
	}
	if status := server.Status(); status.Ready {
		t.Fatalf("draining status got %+v, want unready", status)
	}
}

func TestRequiredHealthFailureFailsWerksReadiness(t *testing.T) {
	server, err := New(WithRequiredCheck("database", func(context.Context) error {
		return errors.New("private provider detail")
	}))
	if err != nil {
		t.Fatal(err)
	}
	opts := append([]app.HandlerOption{app.WithHealthChecks("/live", "/ready")}, server.HealthOptions()...)
	handler := app.New(nil).Handler(opts...)
	for _, tc := range []struct {
		path string
		want int
	}{
		{path: "/ready", want: http.StatusServiceUnavailable},
		{path: "/live", want: http.StatusOK},
	} {
		t.Run(tc.path, func(t *testing.T) {
			w := httptest.NewRecorder()
			handler.ServeHTTP(w, httptest.NewRequest(http.MethodGet, tc.path, nil))
			if got := w.Code; got != tc.want {
				t.Fatalf("probe status got %v, want %v", got, tc.want)
			}
		})
	}
	if status := server.Status(); status.Ready {
		t.Fatalf("required failure status got %+v, want unready", status)
	}
}

func TestHangingHealthCheckIsBoundedAndNotDuplicated(t *testing.T) {
	var calls atomic.Int32
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	server, err := New(WithRequiredCheck("database", func(context.Context) error {
		calls.Add(1)
		<-release // Simulate a dependency that ignores cancellation.
		return nil
	}))
	if err != nil {
		t.Fatal(err)
	}
	handler := app.New(nil).Handler(append([]app.HandlerOption{app.WithHealthChecks("/live", "/ready")}, server.HealthOptions()...)...)
	for i := 0; i < 2; i++ {
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/ready", nil))
		if w.Code != http.StatusServiceUnavailable {
			t.Fatalf("probe %d status = %d, want 503", i+1, w.Code)
		}
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("hanging dependency calls = %d, want one bounded invocation", got)
	}
	if got := server.Status(); got.Ready || got.UnhealthyChecks != 1 {
		t.Fatalf("status after hanging dependency = %+v, want required failure", got)
	}
}
