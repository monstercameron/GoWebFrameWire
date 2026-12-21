//go:build !js || !wasm

package tunnel_test

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/monstercameron/GoWebFrameWerks/rpc/grpcws"
	wire "github.com/monstercameron/GoWebFrameWire"
	"github.com/monstercameron/GoWebFrameWire/identity"
	"github.com/monstercameron/GoWebFrameWire/tunnel"
)

func TestRoutedTunnelValidatesUpstreamResponses(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	const (
		missingStatus = "/test.Service/MissingStatus"
		duplicate     = "/test.Service/Duplicate"
		headerBody    = "/test.Service/HeaderBody"
		httpFailure   = "/test.Service/HTTPFailure"
		invalidType   = "/test.Service/InvalidContentType"
		trailersOnly  = "/test.Service/TrailersOnly"
		validResponse = "/test.Service/Valid"
		truncated     = "/test.Service/Truncated"
		oversized     = "/test.Service/Oversized"
	)
	backend := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.ProtoMajor != 2 {
			t.Errorf("upstream protocol = %q, want HTTP/2", r.Proto)
		}
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("read upstream request: %v", err)
			return
		}

		switch r.URL.Path {
		case missingStatus:
			w.Header().Set("Content-Type", "application/grpc")
			w.Header().Add("Trailer", "Grpc-Status")
			if _, err := w.Write(body); err != nil {
				t.Errorf("write upstream response: %v", err)
			}
		case duplicate, headerBody, httpFailure:
			w.Header().Set("Content-Type", "application/grpc")
			if r.URL.Path == duplicate {
				w.Header().Add("Trailer", "Grpc-Status")
			} else {
				w.Header().Set("Grpc-Status", "0")
			}
			if r.URL.Path == httpFailure {
				w.WriteHeader(http.StatusServiceUnavailable)
			}
			if _, err := w.Write(body); err != nil {
				t.Errorf("write response: %v", err)
			}
			if r.URL.Path == duplicate {
				w.Header().Add("Grpc-Status", "0")
				w.Header().Add("Grpc-Status", "7")
			}
		case invalidType:
			w.Header().Set("Content-Type", "text/plain")
			w.Header().Add("Trailer", "Grpc-Status")
			if _, err := w.Write(body); err != nil {
				t.Errorf("write upstream response: %v", err)
			}
			w.Header().Set("Grpc-Status", "0")
		case trailersOnly:
			w.Header().Set("Content-Type", "application/grpc")
			w.Header().Set("Grpc-Status", "7")
			w.Header().Set("Grpc-Message", "upstream denied")
			w.WriteHeader(http.StatusOK)
		case validResponse:
			w.Header().Set("Content-Type", "application/grpc")
			w.Header().Add("Trailer", "Grpc-Status")
			if _, err := w.Write(body); err != nil {
				t.Errorf("write upstream response: %v", err)
				return
			}
			w.Header().Set("Grpc-Status", "0")
		case truncated:
			w.Header().Set("Content-Type", "application/grpc")
			w.Header().Add("Trailer", "Grpc-Status")
			// End the HTTP/2 stream before the declared gRPC message completes.
			if _, err := w.Write([]byte{0, 0, 0, 0, 8, 'x'}); err != nil {
				t.Errorf("write truncated message: %v", err)
				return
			}
			panic(http.ErrAbortHandler)
		case oversized:
			w.Header().Set("Content-Type", "application/grpc")
			w.Header().Add("Trailer", "Grpc-Status")
			frame, err := grpcws.EncodeLPM(make([]byte, grpcws.DefaultMaxMessageBytes+1), false)
			if err != nil {
				t.Errorf("encode oversized response: %v", err)
				return
			}
			_, _ = w.Write(frame) // The proxy may cancel once it rejects the oversized frame.
			w.Header().Set("Grpc-Status", "0")
		default:
			t.Errorf("unexpected upstream method %q", r.URL.Path)
			http.Error(w, "unexpected method", http.StatusInternalServerError)
		}
	}))
	backend.EnableHTTP2 = true
	backend.StartTLS()
	t.Cleanup(backend.Close)
	roots := x509.NewCertPool()
	roots.AddCert(backend.Certificate())

	routes := map[string]string{
		missingStatus: backend.URL,
		duplicate:     backend.URL,
		headerBody:    backend.URL,
		httpFailure:   backend.URL,
		invalidType:   backend.URL,
		trailersOnly:  backend.URL,
		validResponse: backend.URL,
		truncated:     backend.URL,
		oversized:     backend.URL,
	}
	s, err := wire.New(
		wire.WithAuthenticator("wire-test", testAuthenticator{}),
		wire.WithTunnel(tunnel.Config{
			Routes:    routes,
			TLSConfig: &tls.Config{RootCAs: roots},
			Authorize: func(context.Context, identity.Principal, string, grpcws.Metadata) identity.Outcome {
				return identity.Allow()
			},
			Delegate: func(context.Context, identity.Principal, string, time.Time) (string, error) {
				return "service-test-credential", nil
			},
		}),
	)
	if err != nil {
		t.Fatal(err)
	}
	h := s.Wrap(http.NotFoundHandler())
	front := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.Header.Set("Authorization", "Bearer ingress-credential")
		h.ServeHTTP(w, r)
	}))
	t.Cleanup(front.Close)
	client, err := grpcws.Dial(ctx, "ws"+strings.TrimPrefix(front.URL, "http")+"/_fw/grpc-ws", grpcws.WithOrigin(front.URL))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })

	for _, tc := range []struct {
		name      string
		method    string
		wantValue string
		wantCode  grpcws.Code
		wantError bool
	}{
		{name: "missing status is an error", method: missingStatus, wantCode: grpcws.Internal, wantError: true},
		{name: "invalid content type cannot succeed", method: invalidType, wantCode: grpcws.Internal, wantError: true},
		{name: "duplicate trailers", method: duplicate, wantCode: grpcws.Internal, wantError: true},
		{name: "initial status with data", method: headerBody, wantCode: grpcws.Internal, wantError: true},
		{name: "HTTP failure with OK status", method: httpFailure, wantCode: grpcws.Unavailable, wantError: true},
		{name: "trailers-only error is preserved", method: trailersOnly, wantCode: grpcws.PermissionDenied, wantError: true},
		{name: "valid response succeeds", method: validResponse, wantValue: "request"},
		{name: "truncated HTTP/2 body fails", method: truncated, wantCode: grpcws.Unavailable, wantError: true},
		{name: "over-limit response fails", method: oversized, wantError: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			value, err := grpcws.Unary(ctx, client, tc.method, "request", grpcws.StringCodec{}, grpcws.StringCodec{})
			if tc.wantError {
				if err == nil {
					t.Fatalf("call returned value %q and nil error, want an error", value)
				}
				if tc.wantCode != 0 {
					st, ok := grpcws.FromError(err)
					if !ok || st.Code != tc.wantCode {
						t.Fatalf("call error = %v, want gRPC status %v", err, tc.wantCode)
					}
				}
				return
			}
			if err != nil || value != tc.wantValue {
				t.Fatalf("call got (%q, %v), want (%q, nil)", value, err, tc.wantValue)
			}
		})
	}

	compressedClient, err := grpcws.Dial(ctx, "ws"+strings.TrimPrefix(front.URL, "http")+"/_fw/grpc-ws", grpcws.WithOrigin(front.URL), grpcws.WithCompression(true))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = compressedClient.Close() })
	value, err := grpcws.Unary(ctx, compressedClient, validResponse, "compressed request", grpcws.StringCodec{}, grpcws.StringCodec{})
	if err != nil || value != "compressed request" {
		t.Fatalf("compressed call got (%q, %v), want (%q, nil)", value, err, "compressed request")
	}
	if err := s.Shutdown(ctx); err != nil {
		t.Fatalf("shutdown tunnel: %v", err)
	}
}
