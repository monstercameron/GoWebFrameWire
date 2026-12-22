package main

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/monstercameron/GoWebFrameWerks/rpc/grpcws"
	"github.com/monstercameron/GoWebFrameWire/identity"
	"github.com/monstercameron/GoWebFrameWire/tunnel"
	wire "github.com/monstercameron/GoWebFrameWire/wire"
)

// TestBrowser runs the Wasm client through the real Extended CONNECT path.
// The HTTP/1.1 control exercises only the separate text echo.
func TestBrowser(t *testing.T) {
	if os.Getenv("WIRE_INGRESS_BROWSER") != "1" {
		t.Skip("set WIRE_INGRESS_BROWSER=1 to run Playwright Chromium")
	}
	dir := t.TempDir()
	wasm := filepath.Join(dir, "client.wasm")
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "go", "build", "-o", wasm, "./browserwasm")
	cmd.Env = append(os.Environ(), "GOOS=js", "GOARCH=wasm")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("build Wasm: %v\n%s", err, out)
	}
	for _, tc := range []struct{ name, mode, artifact string }{
		{"typed-fixture", "h2", wasm}, {"wire-bridge", "bridge", wasm}, {"echo", "h2", ""}, {"fallback", "h1", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.mode == "bridge" {
				runWireBridgeBrowser(t, ctx, wasm)
				return
			}
			var frontH2, backH2, backH1, upstreamH2 atomic.Bool
			peer := probeServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				upstreamH2.Store(r.ProtoMajor == 2)
				grpcProbeHandler(w, r)
			}), true)
			backend := backendHandler(peer.URL, peer.Client())
			back := probeServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				backH2.Store(r.ProtoMajor == 2 && r.Method == "CONNECT" && r.Header.Get(":protocol") == "websocket")
				backH1.Store(r.ProtoMajor == 1 && r.Method == "GET" && r.Header.Get("Upgrade") == "websocket")
				backend.ServeHTTP(w, r)
			}), tc.mode == "h2")
			roots := x509.NewCertPool()
			roots.AddCert(back.Certificate())
			client := probeClient(roots)
			t.Cleanup(client.CloseIdleConnections)
			ingress := ingressHandler(back.URL+"/ws", tc.mode, client)
			front := probeServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == "CONNECT" {
					frontH2.Store(r.ProtoMajor == 2 && r.Header.Get(":protocol") == "websocket")
				}
				ingress.ServeHTTP(w, r)
			}), true)
			node := exec.CommandContext(ctx, "node", "browser_probe.cjs", front.URL+"/ws")
			pin := sha256.Sum256(front.Certificate().RawSubjectPublicKeyInfo)
			node.Env = append(os.Environ(), "WASM_PATH="+tc.artifact, "WIRE_TEST_SPKI="+base64.StdEncoding.EncodeToString(pin[:]))
			node.Env = append(node.Env, browserStabilityEnv(t)...)
			output, err := node.CombinedOutput()
			t.Logf("%s", output)
			if err != nil {
				t.Fatalf("browser: %v", err)
			}
			// Only run the direct client after proving the browser reached the peer.
			if !frontH2.Load() || backH2.Load() != (tc.mode == "h2") || backH1.Load() != (tc.mode == "h1") || upstreamH2.Load() != (tc.artifact != "") {
				t.Fatalf("wrong transport: frontend h2=%v backend h2=%v h1=%v gRPC h2=%v", frontH2.Load(), backH2.Load(), backH1.Load(), upstreamH2.Load())
			}
			if tc.artifact != "" {
				checkNativeUnary(t, peer)
			}
		})
	}
}

type browserAuthenticator struct{}

func (browserAuthenticator) Authenticate(context.Context, identity.Credential, string) (identity.Principal, identity.Outcome) {
	return identity.Principal{Subject: "browser-user", Tenant: "tenant-a", Issuer: "wire-ingress-test", Audience: "wire-test", GrantID: "browser-grant", Revision: 1, ExpiresAt: time.Now().Add(time.Minute)}, identity.Allow()
}

func runWireBridgeBrowser(t *testing.T, ctx context.Context, wasm string) {
	t.Helper()
	const method = "/probe.v1.Echo/Unary"
	var ingressConnect, bridgeConnect, serviceHTTP2 atomic.Bool
	service := probeServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		serviceHTTP2.Store(r.ProtoMajor == 2 && r.URL.Path == method)
		if r.ProtoMajor != 2 || r.Header.Get("Authorization") != "Bearer delegated-browser" {
			t.Errorf("service request protocol=%s authorization=%q", r.Proto, r.Header.Get("Authorization"))
		}
		grpcProbeHandler(w, r)
	}), true)
	roots := x509.NewCertPool()
	roots.AddCert(service.Certificate())
	var ingressForwarder atomic.Value
	ingress := probeServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		forwarder, ok := ingressForwarder.Load().(http.Handler)
		if !ok {
			http.Error(w, "ingress not ready", http.StatusServiceUnavailable)
			return
		}
		ingressConnect.Store(r.ProtoMajor == 2 && r.Method == http.MethodConnect && r.Header.Get(":protocol") == "websocket")
		forwarder.ServeHTTP(w, r)
	}), true)
	var verified atomic.Value
	front := probeServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		handler, ok := verified.Load().(http.Handler)
		if !ok {
			http.Error(w, "bridge not ready", http.StatusServiceUnavailable)
			return
		}
		bridgeConnect.Store(r.ProtoMajor == 2 && r.Method == http.MethodConnect && r.Header.Get(":protocol") == "websocket")
		r.Header.Set("Authorization", "Bearer browser-ingress")
		handler.ServeHTTP(w, r)
	}), true)
	server, err := wire.New(
		wire.WithAuthenticator("wire-test", browserAuthenticator{}),
		wire.WithTunnel(tunnel.Config{
			Routes:         map[string]string{method: service.URL},
			AllowedOrigins: []string{ingress.URL},
			TLSConfig:      &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12},
			Authorize: func(_ context.Context, p identity.Principal, got string, _ grpcws.Metadata) identity.Outcome {
				if p.Tenant == "tenant-a" && got == method {
					return identity.Allow()
				}
				return identity.Deny("")
			},
			Delegate: func(_ context.Context, p identity.Principal, got string, deadline time.Time) (string, error) {
				if p.Tenant != "tenant-a" || got != method || deadline.IsZero() {
					return "", errors.New("invalid browser delegation")
				}
				return "delegated-browser", nil
			},
		}),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := server.Shutdown(context.Background()); err != nil {
			t.Errorf("shutdown Wire server: %v", err)
		}
	})
	verified.Store(server.Wrap(http.NotFoundHandler()))

	client := probeClient(func() *x509.CertPool { pool := x509.NewCertPool(); pool.AddCert(front.Certificate()); return pool }())
	defer client.CloseIdleConnections()
	ingressForwarder.Store(ingressHandler(front.URL+"/_fw/grpc-ws", "h2", client))
	pin := sha256.Sum256(ingress.Certificate().RawSubjectPublicKeyInfo)
	node := exec.CommandContext(ctx, "node", "browser_probe.cjs", ingress.URL+"/_fw/grpc-ws")
	node.Env = append(os.Environ(), "WASM_PATH="+wasm, "WIRE_TEST_SPKI="+base64.StdEncoding.EncodeToString(pin[:]))
	node.Env = append(node.Env, browserStabilityEnv(t)...)
	output, err := node.CombinedOutput()
	t.Logf("%s", output)
	if err != nil {
		t.Fatalf("browser through Wire bridge: %v", err)
	}
	if !strings.Contains(string(output), `"response":"typed-browser-response"`) {
		t.Fatalf("missing typed browser response: %s", output)
	}
	if !ingressConnect.Load() || !bridgeConnect.Load() || !serviceHTTP2.Load() {
		t.Fatalf("transport evidence ingress CONNECT=%v bridge CONNECT=%v service HTTP/2=%v", ingressConnect.Load(), bridgeConnect.Load(), serviceHTTP2.Load())
	}
}

func probeServer(t *testing.T, h http.Handler, h2 bool) *httptest.Server {
	t.Helper()
	s := httptest.NewUnstartedServer(h)
	s.EnableHTTP2 = h2
	if h2 {
		s.Config.HTTP2 = &http.HTTP2Config{EnableConnectProtocol: true}
	}
	s.StartTLS()
	t.Cleanup(s.Close)
	return s
}
