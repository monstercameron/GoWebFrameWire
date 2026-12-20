package main

import (
	"context"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"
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
		{"typed", "h2", wasm}, {"echo", "h2", ""}, {"fallback", "h1", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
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
