//go:build !js || !wasm

package tunnel_test

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/monstercameron/GoWebFrameWerks/rpc/grpcws"
	"github.com/monstercameron/GoWebFrameWire/identity"
	"github.com/monstercameron/GoWebFrameWire/tunnel"
	wire "github.com/monstercameron/GoWebFrameWire/wire"
)

// TestReferenceServiceRechecksNativeAndTunnelCalls runs direct HTTP/2 gRPC
// and tunneled calls through the same service authorization and quota state.
func TestReferenceServiceRechecksNativeAndTunnelCalls(t *testing.T) {
	const method = "/reference.Object/Read"
	var mu sync.Mutex
	var quota int
	var seen int
	service := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.ProtoMajor != 2 {
			t.Errorf("service request protocol = %q, want HTTP/2", r.Proto)
		}
		timeout := r.Header.Get("Grpc-Timeout")
		if timeout == "" || timeout[len(timeout)-1] != 'm' {
			t.Error("service did not receive a live call deadline")
		} else if milliseconds, err := strconv.ParseInt(strings.TrimSuffix(timeout, "m"), 10, 64); err != nil || milliseconds <= 0 {
			t.Errorf("invalid service deadline %q", timeout)
		}
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("read request: %v", err)
			return
		}
		request, compressed, consumed, err := grpcws.DecodeLPM(body, grpcws.DefaultMaxMessageBytes)
		if err != nil || compressed || consumed != len(body) {
			t.Errorf("invalid gRPC request framing: compressed=%v consumed=%d err=%v", compressed, consumed, err)
			return
		}
		object := string(request)
		var tenant string
		switch r.Header.Get("Authorization") {
		case "Bearer native-tenant-a", "Bearer delegated-tenant-a":
			tenant = "tenant-a"
		default:
			http.Error(w, "missing recognized identity", http.StatusUnauthorized)
			return
		}
		mu.Lock()
		seen++
		allowed := strings.HasPrefix(object, tenant+"/")
		if allowed {
			quota++
		}
		mu.Unlock()
		w.Header().Set("Content-Type", "application/grpc")
		w.Header().Add("Trailer", "Grpc-Status")
		w.WriteHeader(http.StatusOK)
		if allowed {
			payload, err := grpcws.EncodeLPM([]byte("owned:"+object), false)
			if err != nil {
				t.Errorf("encode service response: %v", err)
				return
			}
			if _, err := w.Write(payload); err != nil {
				t.Errorf("write service response: %v", err)
				return
			}
			w.Header().Set("Grpc-Status", "0")
		} else {
			w.Header().Set("Grpc-Status", "7")
			w.Header().Set("Grpc-Message", "resource access denied")
		}
	}))
	service.EnableHTTP2 = true
	service.StartTLS()
	t.Cleanup(service.Close)
	roots := x509.NewCertPool()
	roots.AddCert(service.Certificate())
	tlsConfig := &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12}

	requestNative := func(ctx context.Context, object string) (string, string, error) {
		payload, err := grpcws.EncodeLPM([]byte(object), false)
		if err != nil {
			return "", "", err
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, service.URL+method, strings.NewReader(string(payload)))
		if err != nil {
			return "", "", err
		}
		req.Header.Set("Content-Type", "application/grpc")
		req.Header.Set("Te", "trailers")
		req.Header.Set("Grpc-Timeout", "3000m")
		req.Header.Set("Authorization", "Bearer native-tenant-a")
		client := &http.Client{Transport: &http.Transport{TLSClientConfig: tlsConfig, ForceAttemptHTTP2: true}}
		defer client.CloseIdleConnections()
		resp, err := client.Do(req)
		if err != nil {
			return "", "", err
		}
		defer resp.Body.Close()
		body, err := io.ReadAll(resp.Body)
		if err != nil {
			return "", "", err
		}
		if len(body) == 0 {
			return "", resp.Trailer.Get("Grpc-Status"), nil
		}
		message, _, _, err := grpcws.DecodeLPM(body, grpcws.DefaultMaxMessageBytes)
		return string(message), resp.Trailer.Get("Grpc-Status"), err
	}

	bridge, err := tunnel.New(tunnel.Config{
		Routes:    map[string]string{method: service.URL},
		TLSConfig: tlsConfig,
		Authorize: func(_ context.Context, p identity.Principal, got string, _ grpcws.Metadata) identity.Outcome {
			if p.Tenant != "tenant-1" || got != method {
				return identity.Deny("")
			}
			return identity.Allow()
		},
		Delegate: func(_ context.Context, p identity.Principal, got string, deadline time.Time) (string, error) {
			if p.Tenant != "tenant-1" || got != method || deadline.IsZero() {
				return "", fmt.Errorf("invalid delegation request")
			}
			return "delegated-tenant-a", nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	s, err := wire.New(wire.WithAuthenticator("wire-test", testAuthenticator{}))
	if err != nil {
		t.Fatal(err)
	}
	verified := s.Wrap(bridge)
	front := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.Header.Set("Authorization", "Bearer ingress-credential")
		verified.ServeHTTP(w, r)
	}))
	t.Cleanup(front.Close)
	client, err := grpcws.Dial(context.Background(), "ws"+strings.TrimPrefix(front.URL, "http"), grpcws.WithOrigin(front.URL))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })

	deadline := time.Now().Add(3 * time.Second)
	ctx, cancel := context.WithDeadline(context.Background(), deadline)
	defer cancel()
	if got, status, err := requestNative(ctx, "tenant-a/document-1"); err != nil || status != "0" || got != "owned:tenant-a/document-1" {
		t.Fatalf("native owned call = (%q, status %q, %v)", got, status, err)
	}
	if _, status, err := requestNative(ctx, "tenant-b/document-2"); err != nil || status != "7" {
		t.Fatalf("native foreign call status = %q, err=%v; want 7", status, err)
	}

	for _, tc := range []struct {
		object string
		want   string
	}{{"tenant-a/document-3", "owned:tenant-a/document-3"}, {"tenant-b/document-4", ""}} {
		got, err := grpcws.Unary(ctx, client, method, tc.object, grpcws.StringCodec{}, grpcws.StringCodec{})
		if tc.want == "" {
			if err == nil {
				t.Fatalf("tunneled foreign resource %q succeeded", tc.object)
			}
		} else if err != nil || got != tc.want {
			t.Fatalf("tunneled owned call got (%q, %v), want %q", got, err, tc.want)
		}
	}
	mu.Lock()
	defer mu.Unlock()
	if seen != 4 || quota != 2 {
		t.Fatalf("service requests=%d quota charges=%d; want 4 requests and 2 authorized charges", seen, quota)
	}
}
