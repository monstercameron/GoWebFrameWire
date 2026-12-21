//go:build !js || !wasm

package wire_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"testing/synctest"
	"time"

	wire "github.com/monstercameron/GoWebFrameWire/wire"
)

func TestNewRejectsInvalidConfigWithoutStarting(t *testing.T) {
	server, err := wire.New(wire.WithDrainDelay(-time.Second))
	if err == nil {
		t.Fatal("New error = nil, want invalid drain delay error")
	}
	if server != nil {
		t.Fatalf("New server = %v, want nil", server)
	}
}

func TestWrapFailsClosedForZeroValueAndNilHandler(t *testing.T) {
	var zero wire.Server
	for _, tc := range []struct {
		name string
		h    http.Handler
	}{
		{name: "zero value", h: zero.Wrap(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
			t.Error("zero-value server called handler")
		}))},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rec := httptest.NewRecorder()
			tc.h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
			if got := rec.Code; got != http.StatusServiceUnavailable {
				t.Fatalf("status = %d, want %d", got, http.StatusServiceUnavailable)
			}
			if got := rec.Header().Get("Cache-Control"); got != "no-store" {
				t.Fatalf("Cache-Control = %q, want no-store", got)
			}
		})
	}

	server, err := wire.New()
	if err != nil {
		t.Fatal(err)
	}
	rec := httptest.NewRecorder()
	server.Wrap(nil).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
	if got := rec.Code; got != http.StatusServiceUnavailable {
		t.Fatalf("nil-handler status = %d, want %d", got, http.StatusServiceUnavailable)
	}
}

func TestInstancesDrainIndependently(t *testing.T) {
	first, err := wire.New()
	if err != nil {
		t.Fatal(err)
	}
	second, err := wire.New()
	if err != nil {
		t.Fatal(err)
	}
	if err := first.BeginDrain(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !first.Draining() || second.Draining() {
		t.Fatalf("draining states = (%t, %t), want (true, false)", first.Draining(), second.Draining())
	}
	for _, tc := range []struct {
		name string
		h    http.Handler
		want int
	}{
		{name: "drained instance", h: first.Wrap(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {})), want: http.StatusServiceUnavailable},
		{name: "independent instance", h: second.Wrap(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusAccepted) })), want: http.StatusAccepted},
	} {
		rec := httptest.NewRecorder()
		tc.h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
		if got := rec.Code; got != tc.want {
			t.Errorf("%s status = %d, want %d", tc.name, got, tc.want)
		}
	}
}

func TestBeginDrainWithdrawsReadinessBeforeStoppingAdmission(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		server, err := wire.New(wire.WithDrainDelay(5 * time.Second))
		if err != nil {
			t.Fatal(err)
		}
		drainDone := make(chan error, 1)
		go func() { drainDone <- server.BeginDrain(context.Background()) }()
		synctest.Wait()
		if !server.Draining() {
			t.Fatal("Draining() = false before delay elapsed, want true")
		}

		called := false
		h := server.Wrap(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			called = true
			w.WriteHeader(http.StatusAccepted)
		}))
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
		if got := rec.Code; got != http.StatusAccepted || !called {
			t.Fatalf("request during withdrawal = status %d, called %t; want status 202, called true", got, called)
		}

		synctest.Sleep(5 * time.Second)
		synctest.Wait()
		select {
		case err := <-drainDone:
			if err != nil {
				t.Fatalf("BeginDrain error = %v, want nil", err)
			}
		default:
			t.Fatal("BeginDrain did not return after propagation delay")
		}
		rec = httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
		if got := rec.Code; got != http.StatusServiceUnavailable {
			t.Fatalf("post-delay status = %d, want %d", got, http.StatusServiceUnavailable)
		}
	})
}

func TestConcurrentBeginDrainCancellationShortensWithdrawal(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		server, err := wire.New(wire.WithDrainDelay(time.Hour))
		if err != nil {
			t.Fatal(err)
		}
		firstDone := make(chan error, 1)
		go func() { firstDone <- server.BeginDrain(context.Background()) }()
		synctest.Wait()

		ctx, cancel := context.WithCancel(context.Background())
		secondDone := make(chan error, 1)
		go func() { secondDone <- server.BeginDrain(ctx) }()
		synctest.Wait()
		cancel()
		synctest.Wait()

		if err := <-secondDone; !errors.Is(err, context.Canceled) {
			t.Fatalf("cancelled BeginDrain error = %v, want context.Canceled", err)
		}
		if err := <-firstDone; err != nil {
			t.Fatalf("first BeginDrain error = %v, want nil after shared stop", err)
		}
		if !server.Draining() {
			t.Fatal("Draining() = false after cancellation, want true")
		}
		rec := httptest.NewRecorder()
		server.Wrap(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {})).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
		if got := rec.Code; got != http.StatusServiceUnavailable {
			t.Fatalf("post-cancellation status = %d, want %d", got, http.StatusServiceUnavailable)
		}
	})
}

func TestShutdownDeadlineCancelsWorkAndRepeatedCallJoinsCleanup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		server, err := wire.New()
		if err != nil {
			t.Fatal(err)
		}
		canceled := make(chan struct{})
		finishCleanup := make(chan struct{})
		requestDone := make(chan struct{})
		h := server.Wrap(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
			<-r.Context().Done()
			close(canceled)
			<-finishCleanup
			close(requestDone)
		}))
		go h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/", nil))
		synctest.Wait()

		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		firstDone := make(chan error, 1)
		go func() { firstDone <- server.Shutdown(ctx) }()
		synctest.Wait()
		if err := <-firstDone; !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("first Shutdown error = %v, want context.DeadlineExceeded", err)
		}
		synctest.Wait()
		select {
		case <-canceled:
		default:
			t.Fatal("deadline did not cancel active request")
		}

		secondDone := make(chan error, 1)
		go func() { secondDone <- server.Shutdown(context.Background()) }()
		synctest.Wait()
		select {
		case err := <-secondDone:
			t.Fatalf("repeated Shutdown returned before cleanup: %v", err)
		default:
		}
		close(finishCleanup)
		synctest.Wait()
		if err := <-secondDone; err != nil {
			t.Fatalf("repeated Shutdown error = %v, want nil", err)
		}
		select {
		case <-requestDone:
		default:
			t.Fatal("request cleanup did not finish")
		}
	})
}

func TestHandlerPanicReleasesRequestForShutdown(t *testing.T) {
	server, err := wire.New()
	if err != nil {
		t.Fatal(err)
	}
	rec := httptest.NewRecorder()
	server.Wrap(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { panic("handler failure") })).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
	if got := rec.Code; got != http.StatusInternalServerError {
		t.Fatalf("panic response status = %d, want %d", got, http.StatusInternalServerError)
	}
	if err := server.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown after panic error = %v, want nil", err)
	}
}

func TestRequestCancellationPropagatesThroughWrap(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		server, err := wire.New()
		if err != nil {
			t.Fatal(err)
		}
		requestCtx, cancel := context.WithCancel(context.Background())
		defer cancel()
		observed := make(chan error, 1)
		h := server.Wrap(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
			<-r.Context().Done()
			observed <- r.Context().Err()
		}))
		go h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/", nil).WithContext(requestCtx))
		synctest.Wait()
		cancel()
		synctest.Wait()
		if err := <-observed; !errors.Is(err, context.Canceled) {
			t.Fatalf("handler context error = %v, want context.Canceled", err)
		}
	})
}
