//go:build !js || !wasm

package tunnel_test

import (
	"bufio"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/monstercameron/GoWebFrameWerks/rpc/grpcws"
	wire "github.com/monstercameron/GoWebFrameWire"
	"github.com/monstercameron/GoWebFrameWire/identity"
	"github.com/monstercameron/GoWebFrameWire/tunnel"
)

type testAuthenticator struct{}

func (testAuthenticator) Authenticate(context.Context, identity.Credential, string) (identity.Principal, identity.Outcome) {
	return identity.Principal{
		Subject: "caller-1", Tenant: "tenant-1", Issuer: "test-issuer", Audience: "wire-test",
		ExpiresAt: time.Now().Add(time.Hour),
	}, identity.Allow()
}

func TestOpenAdmissionRoutesAndDelegatesOverOneConnection(t *testing.T) {
	var dials, requests atomic.Int32
	var gotAuth atomic.Value
	var gotMetadata atomic.Value
	backend := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.ProtoMajor != 2 {
			t.Errorf("expected HTTP/2 upstream, got %s", r.Proto)
		}
		requests.Add(1)
		gotAuth.Store(r.Header.Get("Authorization"))
		gotMetadata.Store(r.Header.Get("X-Request-Tag"))
		w.Header().Set("Content-Type", "application/grpc")
		w.Header().Add("Trailer", "Grpc-Status")
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("read upstream body: %v", err)
			return
		}
		_, _ = w.Write(body)
		w.Header().Set("Grpc-Status", "0")
	}))
	backend.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			dials.Add(1)
		}
	}
	backend.EnableHTTP2 = true
	backend.StartTLS()
	defer backend.Close()
	backendURL := backend.URL
	rootPool := x509.NewCertPool()
	rootPool.AddCert(backend.Certificate())

	var authorized atomic.Int32
	var delegated atomic.Int32
	handler, err := tunnel.New(tunnel.Config{
		Routes: map[string]string{
			"/test.Service/Allowed": backendURL,
			"/test.Service/Denied":  backendURL,
		},
		MetadataKeys: []string{"x-request-tag"},
		TLSConfig:    &tls.Config{RootCAs: rootPool},
		Authorize: func(_ context.Context, p identity.Principal, method string, md grpcws.Metadata) identity.Outcome {
			authorized.Add(1)
			if p.Subject != "caller-1" || md.Get("authorization") != nil {
				return identity.Unauthenticated()
			}
			if method == "/test.Service/Denied" {
				return identity.Deny("")
			}
			return identity.Allow()
		},
		Delegate: func(_ context.Context, p identity.Principal, method string, deadline time.Time) (string, error) {
			delegated.Add(1)
			if p.Subject != "caller-1" || method != "/test.Service/Allowed" || deadline.IsZero() {
				return "", errors.New("unexpected delegation request")
			}
			return "service-test-credential", nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	s, err := wire.New(wire.WithAuthenticator("wire-test", testAuthenticator{}))
	if err != nil {
		t.Fatal(err)
	}
	verified := s.Wrap(handler)
	front := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.Header.Set("Authorization", "Bearer ingress-credential")
		verified.ServeHTTP(w, r)
	}))
	defer front.Close()
	client, err := grpcws.Dial(context.Background(), "ws"+strings.TrimPrefix(front.URL, "http"), grpcws.WithOrigin(front.URL))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = client.Close() }()

	method, err := grpcws.NewMethod("/test.Service/Allowed", grpcws.UnaryMode, grpcws.StringCodec{}, grpcws.StringCodec{})
	if err != nil {
		t.Fatal(err)
	}
	callCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	callCtx = grpcws.WithOutgoingMetadata(callCtx, grpcws.Pairs("x-request-tag", "tag-1"))
	denied, err := grpcws.NewMethod("/test.Service/Denied", grpcws.UnaryMode, grpcws.StringCodec{}, grpcws.StringCodec{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := grpcws.UnaryMethod(callCtx, client, denied, "no-dial"); err == nil {
		t.Fatal("denied call succeeded")
	}
	unknown, err := grpcws.NewMethod("/test.Service/Unknown", grpcws.UnaryMode, grpcws.StringCodec{}, grpcws.StringCodec{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := grpcws.UnaryMethod(callCtx, client, unknown, "no-dial"); err == nil {
		t.Fatal("unregistered call succeeded")
	}
	credentialCtx := grpcws.WithOutgoingMetadata(callCtx, grpcws.Pairs("authorization", "Bearer caller-token"))
	if _, err := grpcws.UnaryMethod(credentialCtx, client, method, "no-forward"); err == nil {
		t.Fatal("caller credential metadata was forwarded")
	}
	if got := dials.Load(); got != 0 {
		t.Fatalf("rejected calls opened %d backend connections", got)
	}
	got, err := grpcws.UnaryMethod(callCtx, client, method, "hello")
	if err != nil || got != "hello" {
		t.Fatalf("allowed call got (%q, %v), want (hello, nil)", got, err)
	}
	if auth := gotAuth.Load(); auth != "Bearer service-test-credential" {
		t.Fatalf("upstream Authorization got %v, want delegated service credential", auth)
	}
	if md := gotMetadata.Load(); md != "tag-1" {
		t.Fatalf("upstream x-request-tag got %v, want tag-1", md)
	}

	if got := requests.Load(); got != 1 {
		t.Fatalf("requests=%d, want one", got)
	}
	if got := dials.Load(); got != 1 {
		t.Fatalf("upstream dials got %d, want 1", got)
	}
	if got := authorized.Load(); got != 2 {
		t.Fatalf("authorizer calls got %d, want 2 (unknown route bypasses admission)", got)
	}
	if got := delegated.Load(); got != 1 {
		t.Fatalf("delegation calls got %d, want 1", got)
	}
}

func TestTunnelAuthenticationAndProtocolFailuresDoNotFallback(t *testing.T) {
	bridge, err := tunnel.New(tunnel.Config{
		Routes: map[string]string{"/test.Service/Call": "https://service.example"},
		Authorize: func(context.Context, identity.Principal, string, grpcws.Metadata) identity.Outcome {
			return identity.Allow()
		},
		Delegate: func(context.Context, identity.Principal, string, time.Time) (string, error) {
			return "service-token", nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	server, err := wire.New(wire.WithAuthenticator("wire-test", testAuthenticator{}))
	if err != nil {
		t.Fatal(err)
	}
	front := httptest.NewServer(server.Wrap(bridge))
	t.Cleanup(front.Close)

	for _, tc := range []struct {
		name       string
		auth       bool
		offer      string
		wantStatus int
	}{
		{name: "authentication failure", offer: grpcws.Subprotocol, wantStatus: http.StatusUnauthorized},
		{name: "omitted offer", auth: true, wantStatus: http.StatusBadRequest},
		{name: "unsupported offer", auth: true, offer: "grpc-ws.v0", wantStatus: http.StatusBadRequest},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req, err := http.NewRequest(http.MethodGet, front.URL+"/", nil)
			if err != nil {
				t.Fatal(err)
			}
			req.Header.Set("Origin", front.URL)
			if tc.offer != "" {
				req.Header.Set("Connection", "Upgrade")
				req.Header.Set("Upgrade", "websocket")
				req.Header.Set("Sec-WebSocket-Version", "13")
				req.Header.Set("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ==")
				req.Header.Set("Sec-WebSocket-Protocol", tc.offer)
			}
			if tc.auth {
				req.Header.Set("Authorization", "Bearer ingress-credential")
			}
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			_ = resp.Body.Close()
			if resp.StatusCode != tc.wantStatus {
				t.Fatalf("response status got %d, want %d", resp.StatusCode, tc.wantStatus)
			}
		})
	}
}

func TestTunnelSelectsSupportedProtocolFromOrderedOffers(t *testing.T) {
	bridge, err := tunnel.New(tunnel.Config{
		Routes: map[string]string{"/test.Service/Call": "https://service.example"},
		Authorize: func(context.Context, identity.Principal, string, grpcws.Metadata) identity.Outcome {
			return identity.Allow()
		},
		Delegate: func(context.Context, identity.Principal, string, time.Time) (string, error) {
			return "service-token", nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	server, err := wire.New(wire.WithAuthenticator("wire-test", testAuthenticator{}))
	if err != nil {
		t.Fatal(err)
	}
	front := httptest.NewServer(server.Wrap(bridge))
	t.Cleanup(front.Close)
	address := strings.TrimPrefix(front.URL, "http://")
	conn, err := net.Dial("tcp", address)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	request := fmt.Sprintf("GET / HTTP/1.1\r\nHost: %s\r\nAuthorization: Bearer ingress-credential\r\nOrigin: %s\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Protocol: other.v2, %s\r\n\r\n", address, front.URL, grpcws.Subprotocol)
	if _, err := conn.Write([]byte(request)); err != nil {
		t.Fatal(err)
	}
	resp, err := http.ReadResponse(bufio.NewReader(conn), &http.Request{Method: http.MethodGet})
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusSwitchingProtocols || resp.Header.Get("Sec-WebSocket-Protocol") != grpcws.Subprotocol {
		t.Fatalf("negotiation got status %d and selected %q, want 101 and %q", resp.StatusCode, resp.Header.Get("Sec-WebSocket-Protocol"), grpcws.Subprotocol)
	}
}

func TestNewRejectsInsecureOrIncompleteConfiguration(t *testing.T) {
	for _, tc := range []struct {
		name string
		cfg  tunnel.Config
	}{
		{name: "missing authorizer", cfg: tunnel.Config{Routes: map[string]string{"/test.Service/Call": "https://service.example"}, Delegate: func(context.Context, identity.Principal, string, time.Time) (string, error) { return "token", nil }}},
		{name: "http route", cfg: tunnel.Config{Routes: map[string]string{"/test.Service/Call": "http://service.example"}, Authorize: func(context.Context, identity.Principal, string, grpcws.Metadata) identity.Outcome {
			return identity.Allow()
		}, Delegate: func(context.Context, identity.Principal, string, time.Time) (string, error) { return "token", nil }}},
		{name: "credential route", cfg: tunnel.Config{Routes: map[string]string{"/test.Service/Call": "https://user:pass@service.example"}, Authorize: func(context.Context, identity.Principal, string, grpcws.Metadata) identity.Outcome {
			return identity.Allow()
		}, Delegate: func(context.Context, identity.Principal, string, time.Time) (string, error) { return "token", nil }}},
		{name: "protected metadata allowlist", cfg: tunnel.Config{Routes: map[string]string{"/test.Service/Call": "https://service.example"}, MetadataKeys: []string{"authorization"}, Authorize: func(context.Context, identity.Principal, string, grpcws.Metadata) identity.Outcome {
			return identity.Allow()
		}, Delegate: func(context.Context, identity.Principal, string, time.Time) (string, error) { return "token", nil }}},
		{name: "disabled TLS verification", cfg: tunnel.Config{Routes: map[string]string{"/test.Service/Call": "https://service.example"}, TLSConfig: &tls.Config{InsecureSkipVerify: true}, Authorize: func(context.Context, identity.Principal, string, grpcws.Metadata) identity.Outcome {
			return identity.Allow()
		}, Delegate: func(context.Context, identity.Principal, string, time.Time) (string, error) { return "token", nil }}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := tunnel.New(tc.cfg); err == nil {
				t.Fatal("New succeeded for invalid configuration")
			}
		})
	}
}
