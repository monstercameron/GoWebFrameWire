//go:build !js || !wasm

package render

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/monstercameron/GoWebFrameWerks/app"
	"github.com/monstercameron/GoWebFrameWerks/h"
	"github.com/monstercameron/GoWebFrameWerks/router"
)

func TestAdmissionQueueBoundsAndCancellation(t *testing.T) {
	synctest.Test(t, testQueue)
}

func testQueue(t *testing.T) {
	a, err := New(Route{Pattern: "/feed", MaxInFlight: 1, MaxQueue: 1, QueueTimeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	release, err := a.Acquire(context.Background(), "/feed")
	if err != nil {
		t.Fatal(err)
	}
	queued := make(chan func(), 1)
	queueErr := make(chan error, 1)
	go func() {
		rel, err := a.Acquire(context.Background(), "/feed")
		if err != nil {
			queueErr <- err
			return
		}
		queued <- rel
	}()
	synctest.Wait()
	if _, err := a.Acquire(context.Background(), "/feed"); err == nil {
		t.Fatal("got nil error for full queue")
	}
	release()
	select {
	case err := <-queueErr:
		t.Fatal(err)
	case rel := <-queued:
		rel()
	case <-time.After(time.Second):
		t.Fatal("queued request did not acquire released slot")
	}

	release, err = a.Acquire(context.Background(), "/feed")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	started := make(chan error, 1)
	go func() {
		_, err := a.Acquire(ctx, "/feed")
		started <- err
	}()
	synctest.Wait()
	cancel()
	if err := <-started; !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v, want context cancellation", err)
	}
	release()
}

func TestQueueDeadlineAndStreamingCommit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a, err := New(Route{Pattern: "/feed", MaxInFlight: 1, MaxQueue: 1, QueueTimeout: time.Second, Shell: []byte("fallback")})
		if err != nil {
			t.Fatal(err)
		}
		release, err := a.Acquire(t.Context(), "/feed")
		if err != nil {
			t.Fatal(err)
		}
		defer release()
		rec := httptest.NewRecorder()
		h := a.Wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if err := http.NewResponseController(w).Flush(); err != nil {
				t.Fatal(err)
			}
			start := time.Now()
			if _, err := a.Acquire(r.Context(), "/feed"); err == nil || time.Since(start) != time.Second {
				t.Fatalf("got error %v after %v, want rejection at queue deadline", err, time.Since(start))
			}
			w.WriteHeader(503)
		}))
		h.ServeHTTP(rec, httptest.NewRequest("GET", "/feed", nil))
		if !rec.Flushed || rec.Code != 200 || rec.Body.Len() != 0 {
			t.Fatalf("got flushed=%v status=%d body=%q, want committed empty stream", rec.Flushed, rec.Code, rec.Body.String())
		}
	})
}

func TestUnrelatedOverloadNeverBecomesShell(t *testing.T) {
	a, err := New(Route{Pattern: "/feed", MaxInFlight: 1, Shell: []byte("shell")})
	if err != nil {
		t.Fatal(err)
	}
	h := a.Wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Retry-After", "1")
		http.Error(w, "service unavailable", http.StatusServiceUnavailable)
	}))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("GET", "/feed", nil))
	if rec.Code != 503 || rec.Body.String() != "service unavailable\n" {
		t.Fatalf("got %d %q, want original 503", rec.Code, rec.Body.String())
	}
}

func TestWerksSSRAdmissionRunsAfterGuardAndFallbackIsOptIn(t *testing.T) {
	var allow atomic.Bool
	var guards atomic.Int32
	mux := router.New()
	mux.Handle("/feed", func(context.Context, *router.Context) h.Node { return h.T("feed page") },
		router.WithGuard(func(context.Context, *router.Context) router.GuardResult {
			guards.Add(1)
			if !allow.Load() {
				return router.Deny(errors.New("forbidden"))
			}
			return router.Allow()
		}),
	)
	a, err := New(Route{Pattern: "/feed", MaxInFlight: 1, Shell: []byte("<!doctype html><title>feed shell</title>")})
	if err != nil {
		t.Fatal(err)
	}
	allow.Store(true)
	for _, mode := range []struct {
		name string
		mode app.SSRMode
	}{{name: "buffered", mode: app.SSRBuffered}, {name: "streamed", mode: app.SSRStream}} {
		t.Run(mode.name, func(t *testing.T) {
			handler := a.Wrap(app.New(mux, app.WithSSRAdmission(a)).Handler(app.WithSSRMode(mode.mode)))
			res, err := a.Acquire(context.Background(), "/feed")
			if err != nil {
				t.Fatal(err)
			}
			fallback := httptest.NewRecorder()
			handler.ServeHTTP(fallback, httptest.NewRequest(http.MethodGet, "/feed", nil))
			if fallback.Code != http.StatusOK || fallback.Body.String() != "<!doctype html><title>feed shell</title>" {
				t.Fatalf("got fallback %d %q headers %v, want safe shell", fallback.Code, fallback.Body.String(), fallback.Header())
			}
			if fallback.Header().Get("Cache-Control") != "private, no-store" || fallback.Header().Get("Content-Type") != "text/html; charset=utf-8" || fallback.Header().Get("Retry-After") != "" {
				t.Fatalf("got fallback headers %v", fallback.Header())
			}
			res()
		})
	}

	allow.Store(false)
	denied := httptest.NewRecorder()
	a.Wrap(app.New(mux, app.WithSSRAdmission(a)).Handler(app.WithSSRMode(app.SSRStream))).ServeHTTP(denied, httptest.NewRequest(http.MethodGet, "/feed", nil))
	if denied.Code == http.StatusOK || denied.Body.String() == "<!doctype html><title>feed shell</title>" {
		t.Fatalf("guard denial became shell: status %d body %q", denied.Code, denied.Body.String())
	}
	if got := guards.Load(); got != 3 {
		t.Fatalf("got %d guard calls, want 3", got)
	}
}

func TestWerksSSRAdmissionReleasesSlotAndDoesNotFallbackOnCanceledRequest(t *testing.T) {
	mux := router.New()
	mux.Handle("/feed", func(context.Context, *router.Context) h.Node { return h.T("rendered") })
	a, err := New(Route{Pattern: "/feed", MaxInFlight: 1, Shell: []byte("safe shell")})
	if err != nil {
		t.Fatal(err)
	}
	handler := a.Wrap(app.New(mux, app.WithSSRAdmission(a)).Handler(app.WithSSRMode(app.SSRBuffered)))
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/feed", nil))
	if response.Code != http.StatusOK || response.Body.String() == "safe shell" {
		t.Fatalf("got normal SSR response %d %q", response.Code, response.Body.String())
	}
	if got := a.routes["/feed"].limit.InFlight(); got != 0 {
		t.Fatalf("got %d occupied slots after render, want 0", got)
	}

	release, err := a.Acquire(context.Background(), "/feed")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	request := httptest.NewRequest(http.MethodGet, "/feed", nil).WithContext(ctx)
	canceled := httptest.NewRecorder()
	handler.ServeHTTP(canceled, request)
	if canceled.Code != http.StatusServiceUnavailable || canceled.Body.String() == "safe shell\n" {
		t.Fatalf("got canceled response %d %q, want overload without shell", canceled.Code, canceled.Body.String())
	}
	release()
}

func TestAdmissionRejectsInvalidConfiguration(t *testing.T) {
	for _, route := range []Route{
		{Pattern: "/x", MaxInFlight: 0},
		{Pattern: "/x", MaxInFlight: 1, MaxQueue: -1},
		{Pattern: "/x", MaxInFlight: 1, MaxQueue: 1},
	} {
		if _, err := New(route); err == nil {
			t.Fatalf("got nil error for invalid route %+v", route)
		}
	}
}
