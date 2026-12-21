//go:build !js || !wasm

package render

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/monstercameron/GoWebFrameWerks/app"
	"github.com/monstercameron/GoWebFrameWerks/h"
	"github.com/monstercameron/GoWebFrameWerks/router"
	"github.com/monstercameron/GoWebFrameWerks/rx"
)

func TestAdmissionQueueBoundsAndCancellation(t *testing.T) {
	synctest.Test(t, testQueue)
}

func TestRenderTimeoutIncludesQueueAndCancelsOnRelease(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a, err := New(Route{Pattern: "/feed", MaxInFlight: 1, MaxQueue: 1, QueueTimeout: time.Second, RenderTimeout: 50 * time.Millisecond})
		if err != nil {
			t.Fatal(err)
		}
		hold, err := a.Acquire(t.Context(), "/feed")
		if err != nil {
			t.Fatal(err)
		}
		type result struct {
			ctx context.Context
			err error
		}
		resultCh := make(chan result, 1)
		go func() {
			ctx, release, err := a.AcquireContext(t.Context(), "/feed")
			if release != nil {
				defer release()
			}
			resultCh <- result{ctx: ctx, err: err}
		}()
		got := <-resultCh
		if !errors.Is(got.err, context.DeadlineExceeded) {
			t.Fatalf("AcquireContext() error = %v, want deadline exceeded", got.err)
		}
		if got.ctx != nil {
			t.Fatal("AcquireContext() returned a context after queue timeout")
		}
		hold()

		ctx, release, err := a.AcquireContext(t.Context(), "/feed")
		if err != nil {
			t.Fatal(err)
		}
		if _, ok := ctx.Deadline(); !ok {
			t.Fatal("AcquireContext() context has no render deadline")
		}
		release()
		if !errors.Is(ctx.Err(), context.Canceled) {
			t.Fatalf("render context after release = %v, want canceled", ctx.Err())
		}
	})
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

func TestWerksRenderDeadlineAndLoaderPressureInBothModes(t *testing.T) {
	for _, mode := range []struct {
		name string
		mode app.SSRMode
	}{{name: "buffered", mode: app.SSRBuffered}, {name: "streamed", mode: app.SSRStream}} {
		t.Run(mode.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				mux := router.New()
				loaderHasDeadline := make(chan bool, 1)
				mux.Handle("/feed", router.Loaded(
					func(ctx context.Context, _ *router.Context) (string, error) {
						_, ok := ctx.Deadline()
						loaderHasDeadline <- ok
						if !ok {
							return "", errors.New("SSR loader context has no route deadline")
						}
						<-ctx.Done()
						return "", ctx.Err()
					},
					func(context.Context, *router.Context, rx.Read[string]) h.Node { return h.P(h.T("loaded")) },
				))
				admission, err := New(Route{Pattern: "/feed", MaxInFlight: 1, RenderTimeout: 25 * time.Millisecond})
				if err != nil {
					t.Fatal(err)
				}
				handler := admission.Wrap(app.New(mux, app.WithSSRAdmission(admission), app.WithSSRObserver(admission.ObserveSSR)).Handler(app.WithSSRMode(mode.mode)))
				response := httptest.NewRecorder()
				handler.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/feed", nil))
				if !<-loaderHasDeadline {
					t.Fatal("SSR loader context has no route deadline")
				}
				if response.Code != http.StatusInternalServerError {
					t.Fatalf("got response %d %q, want loader timeout error", response.Code, response.Body.String())
				}
				pressure := admission.Pressure()
				if pressure.LoaderSamples != 1 || pressure.TotalLoader < 25*time.Millisecond {
					t.Fatalf("loader pressure = samples %d duration %s, want one timed loader of at least 25ms", pressure.LoaderSamples, pressure.TotalLoader)
				}
				if pressure.Active != 0 {
					t.Fatalf("got %d occupied slots after loader timeout", pressure.Active)
				}
			})
		})
	}
}

func TestStreamFlushesBeforeDeferredLoaderCompletesOverHTTP(t *testing.T) {
	started := make(chan struct{})
	loaderHasDeadline := make(chan bool, 1)
	completed := make(chan struct{})
	resume := make(chan struct{})
	mux := router.New()
	mux.Handle("/feed", func(ctx context.Context, _ *router.Context) h.Node {
		resource := rx.NewResource(ctx, func(ctx context.Context) (string, error) {
			_, hasDeadline := ctx.Deadline()
			loaderHasDeadline <- hasDeadline
			close(started)
			select {
			case <-resume:
				close(completed)
				return "deferred-ready", nil
			case <-ctx.Done():
				return "", ctx.Err()
			}
		})
		return h.Suspense(h.P(h.T("loading")), func(context.Context) h.Node {
			return h.Await(resource, func(_ context.Context, value rx.Read[string]) h.Node {
				return h.P(h.T(value.Peek()))
			})
		})
	})
	admission, err := New(Route{Pattern: "/feed", MaxInFlight: 1, RenderTimeout: 3 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	page := admission.Wrap(app.New(mux, app.WithSSRAdmission(admission), app.WithSSRObserver(admission.ObserveSSR)).Handler(app.WithSSRMode(app.SSRStream)))
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Outer-Middleware", "ran")
		page.ServeHTTP(w, r)
	})
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	request, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	t.Cleanup(cancel)
	req, err := http.NewRequestWithContext(request, http.MethodGet, server.URL+"/feed", nil)
	if err != nil {
		t.Fatal(err)
	}
	response, err := server.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if response.Header.Get("X-Outer-Middleware") != "ran" {
		t.Fatalf("outer middleware header missing: %v", response.Header)
	}
	first := make([]byte, 1)
	if _, err := io.ReadFull(response.Body, first); err != nil {
		t.Fatalf("read first streamed byte: %v", err)
	}
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("deferred loader did not start")
	}
	hasDeadline := <-loaderHasDeadline
	select {
	case <-completed:
		t.Fatal("deferred loader completed before first response byte")
	default:
	}
	close(resume)
	remaining, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatalf("read completed stream: %v", err)
	}
	if body := string(first) + string(remaining); !strings.Contains(body, "deferred-ready") {
		t.Fatalf("stream body %q lacks deferred result", body)
	}
	if pressure := admission.Pressure(); pressure.FirstByteSamples != 1 || (hasDeadline && pressure.LoaderSamples != 1) || (!hasDeadline && pressure.LoaderSamples != 0) {
		t.Fatalf("render pressure = %+v, has route deadline %t", pressure, hasDeadline)
	}
}

func TestStreamDisconnectCancelsDeferredLoaderAndReleasesAdmission(t *testing.T) {
	started := make(chan struct{})
	canceled := make(chan struct{})
	finished := make(chan struct{})
	mux := router.New()
	mux.Handle("/feed", func(ctx context.Context, _ *router.Context) h.Node {
		resource := rx.NewResource(ctx, func(ctx context.Context) (string, error) {
			close(started)
			<-ctx.Done()
			close(canceled)
			return "", ctx.Err()
		})
		return h.Suspense(h.P(h.T("loading")), func(context.Context) h.Node {
			return h.Await(resource, func(_ context.Context, value rx.Read[string]) h.Node {
				return h.P(h.T(value.Peek()))
			})
		})
	})
	admission, err := New(Route{Pattern: "/feed", MaxInFlight: 1, RenderTimeout: 3 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	page := admission.Wrap(app.New(mux, app.WithSSRAdmission(admission)).Handler(app.WithSSRMode(app.SSRStream)))
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		page.ServeHTTP(w, r)
		close(finished)
	}))
	t.Cleanup(server.Close)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	t.Cleanup(cancel)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, server.URL+"/feed", nil)
	if err != nil {
		t.Fatal(err)
	}
	response, err := server.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	first := make([]byte, 1)
	if _, err := io.ReadFull(response.Body, first); err != nil {
		_ = response.Body.Close()
		t.Fatalf("read first streamed byte: %v", err)
	}
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		_ = response.Body.Close()
		t.Fatal("deferred loader did not start")
	}
	if err := response.Body.Close(); err != nil {
		t.Fatalf("close response body: %v", err)
	}
	select {
	case <-canceled:
	case <-time.After(2 * time.Second):
		t.Fatal("disconnect did not cancel deferred loader")
	}
	select {
	case <-finished:
	case <-time.After(2 * time.Second):
		t.Fatal("handler did not finish after disconnect")
	}
	if pressure := admission.Pressure(); pressure.Active != 0 {
		t.Fatalf("got %d active admission slots after disconnect", pressure.Active)
	}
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
