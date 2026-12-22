//go:build !js || !wasm

package render

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/monstercameron/GoWebFrameWerks/app"
	"github.com/monstercameron/GoWebFrameWerks/h"
	"github.com/monstercameron/GoWebFrameWerks/router"
	"github.com/monstercameron/GoWebFrameWire/identity"
	"github.com/monstercameron/GoWebFrameWire/internal/authctx"
)

func TestPrivateSSRBrowserIsolationAndCSP(t *testing.T) {
	if os.Getenv("WIRE_RENDER_BROWSER") != "1" {
		t.Skip("set WIRE_RENDER_BROWSER=1 to run Chromium SSR acceptance")
	}
	if os.Getenv("PLAYWRIGHT_MODULE") == "" {
		t.Fatal("PLAYWRIGHT_MODULE must point to an installed Playwright package")
	}

	componentCache := app.NewComponentCache(8)
	mux := router.New()
	mux.Handle("/private", func(ctx context.Context, _ *router.Context) h.Node {
		principal, _ := identity.From(ctx)
		build, _ := ctx.Value(browserBuildKey{}).(string)
		return app.CacheComponent(ctx, "profile", func(context.Context) h.Node {
			return h.Div(h.ID("profile"), h.T(principal.Subject+"-r"+strconv.FormatUint(principal.Revision, 10)+"-"+build))
		})
	})
	page := app.New(mux).Handler(app.WithSSRMode(app.SSRBuffered), app.WithCSPNonce(func(*http.Request) string {
		return "wire-browser-test-nonce"
	}))
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		revision, _ := strconv.ParseUint(r.URL.Query().Get("revision"), 10, 64)
		principal := identity.Principal{
			Subject: r.URL.Query().Get("user"), Tenant: "tenant-browser", Issuer: "https://issuer.example",
			ClientID: "SYN_CLIENT_SECRET", GrantID: "SYN_GRANT_SECRET", Scopes: []string{"profile:read", "SYN_BEARER_SECRET"},
			Revision: revision, ExpiresAt: time.Now().Add(time.Minute),
		}
		ctx := app.WithComponentCache(r.Context(), componentCache)
		ctx = authctx.With(ctx, principal)
		build := r.URL.Query().Get("build")
		ctx = context.WithValue(ctx, browserBuildKey{}, build)
		ctx, err := WithPrivateScope(ctx, "session-"+principal.Subject, "en-US", build)
		if err != nil {
			http.Error(w, "private render unavailable", http.StatusInternalServerError)
			return
		}
		page.ServeHTTP(privateHeaderWriter{ResponseWriter: w}, r.WithContext(ctx))
	})
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)

	profile := filepath.Join(t.TempDir(), "chromium-profile")
	probe := `const { chromium } = require(process.env.PLAYWRIGHT_MODULE);
(async () => {
  const context = await chromium.launchPersistentContext(process.env.WIRE_CHROME_PROFILE, {
    headless: true,
    executablePath: process.env.CHROMIUM_PATH || undefined,
    args: ['--no-sandbox'],
  });
  try {
    const page = await context.newPage();
    await page.addInitScript(() => {
      window.__wireCSPViolations = [];
      document.addEventListener('securitypolicyviolation', event => window.__wireCSPViolations.push(event.effectiveDirective));
    });
    const cases = [
      ['alice', 3, 'build-a', 'alice-r3-build-a'],
      ['bob', 3, 'build-a', 'bob-r3-build-a'],
      ['alice', 4, 'build-a', 'alice-r4-build-a'],
      ['alice', 4, 'build-b', 'alice-r4-build-b'],
      ['alice', 3, 'build-a', 'alice-r3-build-a'],
    ];
    for (const [user, revision, build, expected] of cases) {
      const response = await page.goto(process.argv[1] + '/private?user=' + user + '&revision=' + revision + '&build=' + build, { waitUntil: 'networkidle' });
      const result = await page.evaluate(() => {
        const text = document.querySelector('#__fw_boot')?.textContent || '{}';
        return { profile: document.querySelector('#profile')?.textContent || '', boot: JSON.stringify(JSON.parse(text)), html: document.documentElement.outerHTML, violations: window.__wireCSPViolations || [] };
      });
      const csp = response.headers()['content-security-policy'] || '';
      const leaked = /SYN_(CLIENT|GRANT|BEARER)_SECRET/.test(result.boot + result.html);
      if (!response.ok() || result.profile !== expected || response.headers()['cache-control'] !== 'private, no-store' || leaked || !csp.includes("script-src 'self'") || result.violations.length !== 0) {
        throw new Error(JSON.stringify({ user, revision, build, status: response.status(), profile: result.profile, cacheControl: response.headers()['cache-control'], csp, leaked, violations: result.violations }));
      }
      console.log(JSON.stringify({ user, revision, build, profile: result.profile, cacheControl: response.headers()['cache-control'], leaked, cspViolations: result.violations.length }));
    }
  } finally { await context.close(); }
})().catch(error => { console.error(error); process.exit(1); });`
	cmd := exec.CommandContext(t.Context(), "node", "-e", probe, server.URL)
	cmd.Env = append(os.Environ(), "WIRE_CHROME_PROFILE="+profile)
	output, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("Chromium SSR probe failed: %v\n%s", err, output)
	}
	if strings.Count(string(output), `"cspViolations":0`) != 5 {
		t.Fatalf("Chromium probe output missing case results: %s", output)
	}
	t.Logf("Chromium SSR cases:\n%s", output)
}

type browserBuildKey struct{}
