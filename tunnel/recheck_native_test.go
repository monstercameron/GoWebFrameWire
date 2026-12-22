//go:build !js || !wasm

package tunnel_test

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/monstercameron/GoWebFrameWerks/rpc/grpcws"
	"github.com/monstercameron/GoWebFrameWire/identity"
	"github.com/monstercameron/GoWebFrameWire/tunnel"
	wire "github.com/monstercameron/GoWebFrameWire/wire"
)

// TestRecheckEndsOnlyTheDeniedStream withdraws access to one of two streams
// open on the same connection. The denied one must not deliver its next
// message, and the other must keep running.
func TestRecheckEndsOnlyTheDeniedStream(t *testing.T) {
	const denied, kept = "/test.Service/Denied", "/test.Service/Kept"
	for _, tc := range []struct {
		name string
		deny func() identity.Outcome
	}{
		{"policy denial", func() identity.Outcome { return identity.Deny("") }},
		{"provider failure", identity.Unavailable},
		{"zero outcome", func() identity.Outcome { return identity.Outcome{} }},
		{"panic", func() identity.Outcome { panic("SYN_PRIVATE_DETAIL") }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			send := map[string]chan string{denied: make(chan string, 2), kept: make(chan string, 2)}
			backend := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/grpc")
				w.Header().Add("Trailer", "Grpc-Status")
				for {
					select {
					case m, ok := <-send[r.URL.Path]:
						if !ok {
							w.Header().Set("Grpc-Status", "0")
							return
						}
						_, _ = w.Write(append([]byte{0, 0, 0, 0, byte(len(m))}, m...))
						w.(http.Flusher).Flush()
					case <-r.Context().Done():
						return
					}
				}
			}))
			backend.EnableHTTP2 = true
			backend.StartTLS()
			t.Cleanup(backend.Close)
			roots := x509.NewCertPool()
			roots.AddCert(backend.Certificate())
			var withdrawn atomic.Bool
			bridge, err := tunnel.New(tunnel.Config{
				Routes:    map[string]string{denied: backend.URL, kept: backend.URL},
				TLSConfig: &tls.Config{RootCAs: roots},
				Authorize: func(context.Context, identity.Principal, string, grpcws.Metadata) identity.Outcome {
					return identity.Allow()
				},
				Recheck: func(_ context.Context, p identity.Principal, method string) identity.Outcome {
					if p.Subject != "caller-1" {
						return identity.Unauthenticated()
					}
					if method == denied && withdrawn.Load() {
						return tc.deny()
					}
					return identity.Allow()
				},
				Delegate: func(context.Context, identity.Principal, string, time.Time) (string, error) { return "delegated", nil },
			})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = bridge.Drain(context.Background()) })
			server, err := wire.New(wire.WithAuthenticator("wire-test", testAuthenticator{}))
			if err != nil {
				t.Fatal(err)
			}
			wrapped := server.Wrap(bridge)
			front := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				r.Header.Set("Authorization", "Bearer synthetic")
				wrapped.ServeHTTP(w, r)
			}))
			t.Cleanup(front.Close)
			client, err := grpcws.Dial(ctx, "ws"+strings.TrimPrefix(front.URL, "http"), grpcws.WithOrigin(front.URL))
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = client.Close() })
			open := func(name string) *grpcws.ServerStream[string] {
				t.Helper()
				stream, err := grpcws.OpenServerStream(ctx, client, name, "go", grpcws.StringCodec{}, grpcws.StringCodec{})
				if err != nil {
					t.Fatal(err)
				}
				return stream
			}
			deniedStream, keptStream := open(denied), open(kept)
			recv := func(stream *grpcws.ServerStream[string], want string) {
				t.Helper()
				if got, err := stream.Recv(); err != nil || got != want {
					t.Fatalf("Recv() = (%q, %v), want %q", got, err, want)
				}
			}
			send[denied] <- "d1"
			send[kept] <- "k1"
			recv(deniedStream, "d1")
			recv(keptStream, "k1")

			withdrawn.Store(true)
			send[denied] <- "protected"
			got, err := deniedStream.Recv()
			if st, ok := grpcws.FromError(err); !ok || st.Code != grpcws.PermissionDenied || got != "" {
				t.Fatalf("Recv() after withdrawal = (%q, %v), want no message and PermissionDenied", got, err)
			}
			if strings.Contains(err.Error(), "SYN_PRIVATE_DETAIL") {
				t.Fatalf("status exposes the panic value: %v", err)
			}
			send[kept] <- "k2"
			recv(keptStream, "k2")
		})
	}
}
