//go:build !js || !wasm

package session

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/monstercameron/GoWebFrameWerks/auth"
	"github.com/monstercameron/GoWebFrameWire/identity"
)

func TestBrowserPrivateDataDoesNotCrossLogoutIdentity(t *testing.T) {
	playwright := os.Getenv("PLAYWRIGHT_MODULE")
	chromium := os.Getenv("CHROMIUM_PATH")
	if playwright == "" || chromium == "" {
		t.Skip("PLAYWRIGHT_MODULE and CHROMIUM_PATH are required for browser identity isolation")
	}
	if _, err := os.Stat(playwright); err != nil {
		t.Fatalf("Playwright module: %v", err)
	}
	if _, err := os.Stat(chromium); err != nil {
		t.Fatalf("Chromium executable: %v", err)
	}

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	store := auth.NewMemorySessionStore[user]()
	adapter := newAdapter(t, []byte(strings.Repeat("a", 32)), nil, store)
	mux := http.NewServeMux()
	mux.HandleFunc("POST /login/{subject}", func(w http.ResponseWriter, r *http.Request) {
		subject := r.PathValue("subject")
		if subject != "alice" && subject != "bob" {
			http.NotFound(w, r)
			return
		}
		if err := adapter.Issue(r.Context(), w, auth.Session[user]{
			ID: "browser-" + subject, User: user{Subject: subject}, ExpiresAt: time.Now().Add(time.Hour),
		}); err != nil {
			http.Error(w, "login failed", http.StatusInternalServerError)
		}
	})
	mux.HandleFunc("POST /logout", func(w http.ResponseWriter, r *http.Request) {
		if err := adapter.SignOut(w, r); err != nil {
			http.Error(w, "logout failed", http.StatusUnauthorized)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
	private := func(w http.ResponseWriter, r *http.Request, fragment bool) {
		credential, err := identity.NewCredential(r.Header)
		if err != nil {
			http.Error(w, "authentication required", http.StatusUnauthorized)
			return
		}
		principal, outcome := adapter.Authenticate(r.Context(), credential, "web-app")
		if outcome.Err() != nil {
			http.Error(w, "authentication required", http.StatusUnauthorized)
			return
		}
		w.Header().Set("Cache-Control", "private, no-store")
		w.Header().Set("Vary", "Cookie")
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		if fragment {
			_, _ = fmt.Fprintf(w, `<div id="private-fragment">fragment:%s</div>`, principal.Subject)
			return
		}
		_, _ = fmt.Fprintf(w, `<!doctype html><title>Private page</title><main id="private-page">user:%s</main>`, principal.Subject)
	}
	mux.HandleFunc("GET /private", func(w http.ResponseWriter, r *http.Request) { private(w, r, false) })
	mux.HandleFunc("GET /fragment", func(w http.ResponseWriter, r *http.Request) { private(w, r, true) })
	mux.HandleFunc("GET /other", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("other page")) })
	server := httptest.NewUnstartedServer(mux)
	server.Listener = listener
	server.StartTLS()
	t.Cleanup(server.Close)

	profile := filepath.Join(t.TempDir(), "chromium-profile")
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	const browserScript = `
import assert from 'node:assert/strict';
import { pathToFileURL } from 'node:url';
const { chromium } = await import(pathToFileURL(process.env.PLAYWRIGHT_MODULE).href);
const context = await chromium.launchPersistentContext(process.env.WIRE_BROWSER_PROFILE, {
  headless: true, executablePath: process.env.CHROMIUM_PATH, ignoreHTTPSErrors: true
});
try {
  const page = context.pages()[0] ?? await context.newPage();
  const origin = process.env.WIRE_BROWSER_ORIGIN;
  const signIn = async subject => {
    const response = await page.request.post(origin + '/login/' + subject);
    assert.equal(response.status(), 200, subject + ' sign-in');
  };
  await signIn('alice');
  const first = await page.goto(origin + '/private');
  assert.equal(first.headers()['cache-control'], 'private, no-store');
  assert.match(await page.locator('#private-page').innerText(), /user:alice/);
  const fragmentResponse = await page.evaluate(async () => {
    const response = await fetch('/fragment');
    document.body.insertAdjacentHTML('beforeend', await response.text());
    return {status: response.status, cache: response.headers.get('cache-control')};
  });
  assert.equal(fragmentResponse.status, 200);
  assert.equal(fragmentResponse.cache, 'private, no-store');
  assert.match(await page.locator('#private-fragment').innerText(), /fragment:alice/);

  await page.goto(origin + '/other');
  const logout = await page.request.post(origin + '/logout');
  assert.equal(logout.status(), 204);
  assert.equal((await context.cookies()).some(cookie => cookie.name === 'fw_session'), false, 'Alice cookie remains after logout');
  await signIn('bob');
  await page.goBack();
  assert.match(page.url(), /\/private$/, 'browser history did not restore the private page');
  const visible = await page.locator('body').innerText();
  assert.doesNotMatch(visible, /alice/i, 'Alice data returned from bfcache: ' + visible);

  const second = await page.goto(origin + '/private');
  assert.equal(second.status(), 200);
  assert.match(await page.locator('#private-page').innerText(), /user:bob/);
  assert.doesNotMatch(await page.locator('body').innerText(), /alice/i);
  const fragment = await page.evaluate(async () => {
    const response = await fetch('/fragment');
    return {status: response.status, body: await response.text()};
  });
  assert.equal(fragment.status, 200);
  assert.match(fragment.body, /fragment:bob/);
  assert.doesNotMatch(fragment.body, /alice/i);
  console.log('WIRE_BROWSER_IDENTITY_ISOLATION_OK Chromium ' + browserVersion(context) + ' cache=no-store fragment=isolated logout-cookie=cleared bfcache=clean');
} finally { await context.close(); }
function browserVersion(context) { return context.browser()?.version() ?? 'Chromium'; }
`
	command := exec.CommandContext(ctx, "node", "--input-type=module", "-e", browserScript)
	command.Env = append(os.Environ(), "PLAYWRIGHT_MODULE="+playwright, "CHROMIUM_PATH="+chromium, "WIRE_BROWSER_PROFILE="+profile, "WIRE_BROWSER_ORIGIN="+server.URL)
	output, err := command.CombinedOutput()
	if err != nil {
		t.Fatalf("browser identity isolation failed: %v\n%s", err, output)
	}
	if !strings.Contains(string(output), "WIRE_BROWSER_IDENTITY_ISOLATION_OK") {
		t.Fatalf("browser identity isolation did not report success:\n%s", output)
	}
	t.Log(strings.TrimSpace(string(output)))
}
