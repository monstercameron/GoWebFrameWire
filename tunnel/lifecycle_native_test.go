//go:build !js || !wasm

package tunnel_test

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/monstercameron/GoWebFrameWerks/rpc"
	"github.com/monstercameron/GoWebFrameWerks/rpc/grpcws"
	"github.com/monstercameron/GoWebFrameWire/identity"
	"github.com/monstercameron/GoWebFrameWire/tunnel"
	wire "github.com/monstercameron/GoWebFrameWire/wire"
)

func TestWireTunnelCancellationTraceAndDrain(t *testing.T) {
	ctx, stop := context.WithTimeout(t.Context(), 8*time.Second)
	defer stop()
	const slow = "/feed.Feed/Wait"
	const fast = "/feed.Feed/Read"
	const drainMethod = "/feed.Feed/DrainWait"
	headers := make(chan rpc.TraceContext, 4)
	cancelled := make(chan struct{})
	drainCancelled := make(chan struct{})
	backend := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.ProtoMajor != 2 || r.Header.Get("Authorization") != "Bearer delegated" || r.Header.Get("Cookie") != "" {
			t.Error("expected HTTP/2 with delegated authentication only")
		}
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
			return
		}
		span, ok := rpc.ParseTraceparent(r.Header.Get("Traceparent"))
		if !ok {
			t.Error("missing upstream trace")
		}
		headers <- span
		if r.URL.Path == slow || r.URL.Path == drainMethod {
			select {
			case <-r.Context().Done():
				if r.URL.Path == slow {
					close(cancelled)
				} else {
					close(drainCancelled)
				}
			case <-ctx.Done():
			}
			return
		}
		w.Header().Set("Content-Type", "application/grpc")
		w.Header().Add("Trailer", "Grpc-Status")
		if _, err := w.Write(body); err != nil {
			t.Error(err)
		}
		w.Header().Set("Grpc-Status", "0")
	}))
	backend.EnableHTTP2 = true
	backend.StartTLS()
	t.Cleanup(backend.Close)
	roots := x509.NewCertPool()
	roots.AddCert(backend.Certificate())
	cfg := tunnel.Config{
		Routes:       map[string]string{slow: backend.URL, fast: backend.URL, drainMethod: backend.URL},
		MetadataKeys: []string{"traceparent"},
		TLSConfig:    &tls.Config{RootCAs: roots},
		Authorize: func(context.Context, identity.Principal, string, grpcws.Metadata) identity.Outcome {
			return identity.Allow()
		},
		Delegate: func(context.Context, identity.Principal, string, time.Time) (string, error) { return "delegated", nil },
	}
	if _, err := wire.New(wire.WithTunnel(cfg)); err == nil {
		t.Fatal("accepted tunnel without authenticator")
	}
	s, err := wire.New(wire.WithAuthenticator("wire-test", testAuthenticator{}), wire.WithTunnel(cfg))
	if err != nil {
		t.Fatal(err)
	}
	wrapped := s.Wrap(http.NotFoundHandler())
	path := "/_fw/grpc-ws"
	for _, tc := range []struct {
		auth          bool
		origin, offer string
		want          int
	}{
		{false, "http://example.test", "grpc-ws.v1", 401},
		{true, "", "grpc-ws.v1", 403},
		{true, "http://other.test", "grpc-ws.v1", 403},
		{true, "http://example.test", "", 400},
	} {
		r := httptest.NewRequest("GET", "http://example.test"+path, nil)
		if tc.auth {
			r.Header.Set("Authorization", "Bearer user")
		}
		r.Header.Set("Origin", tc.origin)
		r.Header.Set("Sec-WebSocket-Protocol", tc.offer)
		rec := httptest.NewRecorder()
		wrapped.ServeHTTP(rec, r)
		if rec.Code != tc.want {
			t.Errorf("handshake %v: got %d", tc, rec.Code)
		}
	}
	front := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// The native test client has no cookie jar. Supply a synthetic session at the edge.
		r.Header.Set("Cookie", "session=synthetic")
		wrapped.ServeHTTP(w, r)
	}))
	t.Cleanup(front.Close)
	client, err := grpcws.Dial(ctx, "ws"+strings.TrimPrefix(front.URL, "http")+path, grpcws.WithOrigin(front.URL))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = client.Close() }()
	invoke := func(ctx context.Context, name string, tc rpc.TraceContext) error {
		ctx = grpcws.WithOutgoingMetadata(ctx, grpcws.Pairs("traceparent", rpc.FormatTraceparent(tc)))
		v, err := grpcws.Unary(ctx, client, name, "ok", grpcws.StringCodec{}, grpcws.StringCodec{})
		if err == nil && v != "ok" {
			return errors.New("incorrect response")
		}
		return err
	}
	checkParent := func(parent rpc.TraceContext) {
		t.Helper()
		select {
		case child := <-headers:
			if child.TraceID != parent.TraceID || child.SpanID == parent.SpanID || child.Sampled {
				t.Fatalf("wrong upstream context %+v for %+v", child, parent)
			}
		case <-ctx.Done():
			t.Fatal("backend did not receive request")
		}
	}
	first, second := rpc.NewTraceContext(), rpc.NewTraceContext()
	child, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- invoke(child, slow, first) }()
	checkParent(first)
	if err := invoke(ctx, fast, second); err != nil {
		t.Fatal(err)
	}
	checkParent(second)
	cancel()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("cancelled call succeeded")
		}
	case <-ctx.Done():
		t.Fatal("slow client did not exit")
	}
	select {
	case <-cancelled:
	case <-ctx.Done():
		t.Fatal("backend missed cancellation")
	}
	activeDone := make(chan error, 1)
	go func() { activeDone <- invoke(ctx, drainMethod, rpc.NewTraceContext()) }()
	select {
	case <-headers:
	case <-ctx.Done():
		t.Fatal("active drain call did not reach upstream")
	}
	shutdownCtx, stopShutdown := context.WithTimeout(ctx, 50*time.Millisecond)
	err = s.Shutdown(shutdownCtx)
	stopShutdown()
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Shutdown with active tunnel = %v, want context deadline", err)
	}
	select {
	case <-drainCancelled:
	case <-ctx.Done():
		t.Fatal("shutdown did not cancel active upstream call")
	}
	select {
	case <-activeDone:
	case <-ctx.Done():
		t.Fatal("shutdown did not join active browser call")
	}
	if err := s.Shutdown(ctx); err != nil {
		t.Fatalf("repeated shutdown after forced tunnel close: %v", err)
	}
	if err := s.BeginDrain(ctx); err != nil {
		t.Fatal(err)
	}
	if err := invoke(ctx, fast, second); err == nil {
		t.Fatal("accepted new OPEN during drain")
	} else if st, ok := grpcws.FromError(err); !ok || st.Code != grpcws.Unavailable {
		t.Fatalf("OPEN during drain = %v, want Unavailable", err)
	}
	if err := s.Shutdown(ctx); err != nil {
		t.Fatalf("drain idle socket: %v", err)
	}
	if err := invoke(ctx, fast, second); err == nil {
		t.Fatal("accepted OPEN after shutdown")
	}
}
