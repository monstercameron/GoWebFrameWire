//go:build !js || !wasm

package wire_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/monstercameron/GoWebFrameWerks/rpc"
	"github.com/monstercameron/GoWebFrameWire/identity"
	wire "github.com/monstercameron/GoWebFrameWire/wire"
)

func TestProtectedStreamAdmissionDenialPrecedesHeaders(t *testing.T) {
	contract := rpc.NewRegistry()
	stream := rpc.Stream[string, string](contract, "feed.live")
	var handlerCalls atomic.Int32
	server, err := wire.New(
		wire.WithRegistry(contract),
		wire.WithAuthenticator("web-app", &authResult{principal: authPrincipal(), outcome: identity.Allow()}),
		wire.WithStream(stream, func(context.Context, string, *rpc.StreamWriter[string]) error {
			handlerCalls.Add(1)
			return nil
		}, func(context.Context, identity.Principal) identity.Outcome { return identity.Deny("FW-AUTH-DENIED") }),
	)
	if err != nil {
		t.Fatal(err)
	}

	req := httptest.NewRequest(http.MethodPost, "/_fw/rpc/feed.live", nil)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer fixture")
	rec := httptest.NewRecorder()
	server.Wrap(server.Binding().HTTPHandler()).ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusForbidden)
	}
	if got := rec.Header().Get("Content-Type"); got == "text/event-stream; charset=utf-8" {
		t.Fatalf("denied response committed SSE headers: %q", got)
	}
	if got := handlerCalls.Load(); got != 0 {
		t.Fatalf("stream handler calls = %d, want 0", got)
	}
}

func TestStreamSetupTimeoutPrecedesHeaders(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		reg := rpc.NewRegistry()
		stream := rpc.Stream[string, string](reg, "feed.live")
		op := admissionTestOperation(t, stream.Name())
		pool := rpc.NewConcurrencyLimiter(rpc.ConcurrencyConfig{MaxInFlight: 1, MaxQueue: 1, QueueTimeout: time.Minute})
		release, err := pool.Acquire(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		defer release()
		server, err := wire.New(wire.WithRegistry(reg),
			wire.WithAuthenticator("web-app", &authResult{principal: authPrincipal(), outcome: identity.Allow()}),
			wire.WithLimits(op, wire.WithTimeout(time.Second), wire.WithConcurrency(pool)),
			wire.WithStream(stream, func(context.Context, string, *rpc.StreamWriter[string]) error {
				t.Error("timed-out subscription reached handler")
				return nil
			}, func(ctx context.Context, _ identity.Principal) identity.Outcome {
				if _, ok := ctx.Deadline(); !ok {
					t.Error("missing stream admission deadline")
				}
				<-time.After(300 * time.Millisecond)
				return identity.Allow()
			}))
		if err != nil {
			t.Fatal(err)
		}
		r := httptest.NewRequest(http.MethodPost, "/_fw/rpc/feed.live", nil)
		r.Header.Set("Content-Type", "application/json")
		r.Header.Set("Authorization", "Bearer fixture")
		w := httptest.NewRecorder()
		start := time.Now()
		server.Wrap(server.Binding().HTTPHandler()).ServeHTTP(w, r)
		if w.Code != 504 || w.Flushed || time.Since(start) != time.Second || pool.InFlight() != 1 {
			t.Fatalf("got %d, flushed %t, elapsed %v, slots %d", w.Code, w.Flushed, time.Since(start), pool.InFlight())
		}
	})
}

func TestProtectedStreamPropagatesRequestCancellation(t *testing.T) {
	contract := rpc.NewRegistry()
	stream := rpc.Stream[string, string](contract, "feed.live")
	started := make(chan struct{})
	finished := make(chan error, 1)
	server, err := wire.New(
		wire.WithRegistry(contract),
		wire.WithAuthenticator("web-app", &authResult{principal: authPrincipal(), outcome: identity.Allow()}),
		wire.WithStream(stream, func(ctx context.Context, _ string, _ *rpc.StreamWriter[string]) error {
			close(started)
			<-ctx.Done()
			finished <- ctx.Err()
			return ctx.Err()
		}, func(context.Context, identity.Principal) identity.Outcome { return identity.Allow() }),
	)
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	req := httptest.NewRequest(http.MethodPost, "/_fw/rpc/feed.live", nil).WithContext(ctx)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer fixture")
	rec := httptest.NewRecorder()
	done := make(chan struct{})
	go func() {
		defer close(done)
		server.Wrap(server.Binding().HTTPHandler()).ServeHTTP(rec, req)
	}()
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("stream handler did not start")
	}
	if got := server.Status().ActiveSSE; got != 1 {
		t.Fatalf("active SSE handlers = %d, want 1", got)
	}
	cancel()
	select {
	case err := <-finished:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("handler context error = %v, want context.Canceled", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("stream handler did not observe cancellation")
	}
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("HTTP stream handler did not finish")
	}
	if got := server.Status().ActiveSSE; got != 0 {
		t.Fatalf("active SSE handlers after cancellation = %d, want 0", got)
	}
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d after admitted stream cancellation", rec.Code, http.StatusOK)
	}
}

type streamQuota struct{ calls atomic.Int32 }

func (q *streamQuota) Allow(context.Context, string) (bool, time.Duration, error) {
	return q.calls.Add(1) == 1, 0, nil
}

func TestProtectedStreamSingleAdmissionAndExpiry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		contract := rpc.NewRegistry()
		stream := rpc.Stream[string, string](contract, "feed.live")
		op, err := identity.NewOperation(stream.Name())
		if err != nil {
			t.Fatal(err)
		}
		user := authPrincipal()
		user.ExpiresAt = time.Now().Add(time.Second)
		quota := new(streamQuota)
		admission := &admissionResult{outcome: identity.Allow()}
		var finished error
		server, err := wire.New(wire.WithRegistry(contract),
			wire.WithAuthenticator("web-app", &authResult{principal: user, outcome: identity.Allow()}),
			wire.WithLimits(op, wire.WithQuota(wire.PerSubject, quota), wire.WithTimeout(50*time.Millisecond)),
			wire.WithStream(stream, func(ctx context.Context, _ string, _ *rpc.StreamWriter[string]) error {
				<-ctx.Done()
				finished = ctx.Err()
				return finished
			}, admission.check))
		if err != nil {
			t.Fatal(err)
		}
		req := httptest.NewRequest(http.MethodPost, "/_fw/rpc/feed.live", nil)
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer fixture")
		rec := httptest.NewRecorder()
		server.Wrap(server.Binding().HTTPHandler()).ServeHTTP(rec, req)
		if rec.Code != 200 || !errors.Is(finished, context.DeadlineExceeded) || !time.Now().Equal(user.ExpiresAt) {
			t.Fatalf("status %d, handler %v at %v, want expiry at %v", rec.Code, finished, time.Now(), user.ExpiresAt)
		}
		if admission.called != 1 || quota.calls.Load() != 1 {
			t.Fatalf("admissions %d, debits %d, want one each", admission.called, quota.calls.Load())
		}
	})
}
