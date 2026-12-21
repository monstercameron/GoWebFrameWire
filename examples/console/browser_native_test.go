//go:build !js || !wasm

package console

import (
	"context"
	"crypto/rand"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	"github.com/monstercameron/GoWebFrameWerks/rpc"
	"github.com/monstercameron/GoWebFrameWire/identity"
	"github.com/monstercameron/GoWebFrameWire/operator"
	wire "github.com/monstercameron/GoWebFrameWire/wire"
)

type browserSession struct{}

func (browserSession) Authenticate(_ context.Context, c identity.Credential, audience string) (identity.Principal, identity.Outcome) {
	if c.Header().Get("Cookie") != "console=fixture" {
		return identity.Principal{}, identity.Unauthenticated()
	}
	return identity.Principal{
		Tenant: "feed", Subject: "human", Issuer: "fixture", ClientID: "browser",
		Audience: audience, Revision: 1, ExpiresAt: time.Now().Add(time.Minute),
	}, identity.Allow()
}

func TestBrowserConsole(t *testing.T) {
	if os.Getenv("WIRE_CONSOLE_BROWSER") != "1" {
		t.Skip("set WIRE_CONSOLE_BROWSER=1 to run Playwright Chromium")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	wasm := filepath.Join(t.TempDir(), "console.wasm")
	cmd := exec.CommandContext(ctx, "go", "build", "-o", wasm, "./browserwasm")
	cmd.Env = append(os.Environ(), "GOOS=js", "GOARCH=wasm", "CGO_ENABLED=0")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("build console: %v\n%s", err, out)
	}
	op, err := identity.NewOperation("operator.status.read")
	if err != nil {
		t.Fatal(err)
	}
	server, err := wire.New(wire.WithAuthenticator("console", browserSession{}),
		wire.WithOperation(op, func(context.Context, identity.Principal) identity.Outcome { return identity.Allow() }))
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		shutdown, stop := context.WithTimeout(context.Background(), 3*time.Second)
		defer stop()
		if err := server.Shutdown(shutdown); err != nil {
			t.Error(err)
		}
	}()
	var revoked atomic.Bool
	monitor, err := operator.New(server, operator.Config{
		ApplicationID: "feed-a", Operation: op, Interval: time.Second,
		Access: func(_ context.Context, p identity.Principal, app string) identity.Outcome {
			if p.Subject != "human" || app != "feed-a" {
				return identity.Deny("")
			}
			return identity.Allow()
		},
		Revision: func(context.Context, identity.Principal) (uint64, error) {
			if revoked.Load() {
				return 2, nil
			}
			return 1, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, r *http.Request) {
		http.SetCookie(w, &http.Cookie{Name: "console", Value: "fixture", HttpOnly: true, SameSite: http.SameSiteStrictMode})
		nonce := rand.Text()
		w.Header().Set("Content-Security-Policy", "default-src 'self'; style-src 'self' 'nonce-"+nonce+"'; script-src 'self' 'wasm-unsafe-eval'; object-src 'none'; base-uri 'none'")
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		if _, err := w.Write([]byte(`<!doctype html><html lang="en"><title>Wire console test</title><div id="app"></div><script nonce="` + nonce + `" src="/wasm_exec.js"></script><script src="/start.js"></script></html>`)); err != nil {
			t.Error(err)
		}
	})
	mux.HandleFunc("GET /favicon.ico", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) })
	mux.HandleFunc("GET /start.js", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/javascript")
		if _, err := w.Write([]byte(`const go = new Go(); WebAssembly.instantiateStreaming(fetch('/console.wasm'), go.importObject).then(({instance}) => go.run(instance));`)); err != nil {
			t.Error(err)
		}
	})
	mux.HandleFunc("GET /wasm_exec.js", func(w http.ResponseWriter, r *http.Request) {
		http.ServeFile(w, r, filepath.Join(runtime.GOROOT(), "lib", "wasm", "wasm_exec.js"))
	})
	mux.HandleFunc("GET /console.wasm", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/wasm")
		http.ServeFile(w, r, wasm)
	})
	mux.HandleFunc("POST /revoke", func(w http.ResponseWriter, r *http.Request) {
		revoked.Store(true)
		w.WriteHeader(http.StatusNoContent)
	})
	var attempts atomic.Int64
	stream := operator.Stream(rpc.NewRegistry())
	live := http.StripPrefix("/_fw/rpc", monitor.StreamHandler())
	mux.HandleFunc("/_fw/rpc/"+stream.Name(), func(w http.ResponseWriter, r *http.Request) {
		attempts.Add(1)
		live.ServeHTTP(w, r)
	})
	var draftAttempts atomic.Int64
	mux.HandleFunc("POST /_fw/rpc/"+DraftStream.Name(), func(w http.ResponseWriter, _ *http.Request) {
		draftAttempts.Add(1)
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		if _, err := w.Write([]byte("id: 1\ndata: {\"preview\":\"first chunk\"}\n\n")); err != nil {
			t.Error(err)
			return
		}
		w.(http.Flusher).Flush()
		// End without the terminal event so the Wasm reader reports truncation.
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()
	node := exec.CommandContext(ctx, "node", "browser_probe.cjs", srv.URL)
	if out, err := node.CombinedOutput(); err != nil {
		t.Fatalf("browser: %v\n%s", err, out)
	} else {
		t.Logf("%s", out)
	}
	if !revoked.Load() || attempts.Load() != 1 || draftAttempts.Load() != 1 {
		t.Fatalf("revoked %v, operator attempts %d, draft attempts %d, want true, one and one", revoked.Load(), attempts.Load(), draftAttempts.Load())
	}
}
