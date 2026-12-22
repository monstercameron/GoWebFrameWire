//go:build !js || !wasm

package wire_test

import (
	"context"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/monstercameron/GoWebFrameWire/boundary"
	wire "github.com/monstercameron/GoWebFrameWire/wire"
)

func TestNestedWrapOfSameServerAdmitsAndLogsOnce(t *testing.T) {
	var logs syncBuffer
	s, err := wire.New(wire.WithLogger(slog.New(slog.NewTextHandler(&logs, nil))))
	if err != nil {
		t.Fatal(err)
	}
	var activeInside int
	inner := s.Wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		activeInside = s.Status().ActiveStreams
		_, _ = w.Write([]byte("inner"))
	}))
	outer := s.Wrap(inner)
	rec := httptest.NewRecorder()
	outer.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
	if rec.Body.String() != "inner" || rec.Code != http.StatusOK {
		t.Fatalf("response = %d %q, want 200 inner", rec.Code, rec.Body.String())
	}
	if activeInside != 1 {
		t.Fatalf("active requests inside nested Wrap = %d, want one admission", activeInside)
	}
	shutdownOK(t, s)
	if n := strings.Count(logs.String(), `msg="http request complete"`); n != 1 {
		t.Fatalf("completion records = %d, want 1: %q", n, logs.String())
	}
	if n := strings.Count(logs.String(), "request_id="); n != 1 {
		t.Fatalf("request_id fields = %d, want 1: %q", n, logs.String())
	}
}

func TestNestedWrapStillRunsBoundaryChecks(t *testing.T) {
	var logs syncBuffer
	s, err := wire.New(
		wire.WithLogger(slog.New(slog.NewTextHandler(&logs, nil))),
		wire.WithBoundary(boundary.Config{Hosts: []string{"app.example.test"}, PublicOrigins: []string{"https://app.example.test"}}),
	)
	if err != nil {
		t.Fatal(err)
	}
	innerReached := false
	inner := s.Wrap(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { innerReached = true }))
	// The outer handler changes the authority before the inner Wrap runs.
	outer := s.Wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.Host = "evil.example.test"
		inner.ServeHTTP(w, r)
	}))
	req := httptest.NewRequest(http.MethodGet, "http://app.example.test/", nil)
	rec := httptest.NewRecorder()
	outer.ServeHTTP(rec, req)
	if innerReached {
		t.Fatal("inner handler ran although the boundary denies the host")
	}
	if rec.Code != http.StatusForbidden {
		t.Fatalf("status = %d, want 403 from the inner boundary", rec.Code)
	}
	shutdownOK(t, s)
}

func TestNestedWrapOfDifferentServersKeepsSeparateAdmission(t *testing.T) {
	var logs syncBuffer
	logger := slog.New(slog.NewTextHandler(&logs, nil))
	outerServer, err := wire.New(wire.WithLogger(logger))
	if err != nil {
		t.Fatal(err)
	}
	innerServer, err := wire.New(wire.WithLogger(logger))
	if err != nil {
		t.Fatal(err)
	}
	inner := innerServer.Wrap(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	rec := httptest.NewRecorder()
	outerServer.Wrap(inner).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	shutdownOK(t, outerServer)
	shutdownOK(t, innerServer)
	if n := strings.Count(logs.String(), `msg="http request complete"`); n != 2 {
		t.Fatalf("completion records = %d, want 2 for two Servers: %q", n, logs.String())
	}
}

func TestNestedWrapRefusedWhenInnerServerStopped(t *testing.T) {
	outer, err := wire.New()
	if err != nil {
		t.Fatal(err)
	}
	inner, err := wire.New()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_ = inner.BeginDrain(ctx)
	rec := httptest.NewRecorder()
	outer.Wrap(inner.Wrap(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		t.Error("stopped server admitted a nested request")
	}))).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503", rec.Code)
	}
}
