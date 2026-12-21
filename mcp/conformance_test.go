package mcp

import (
	"context"
	"encoding/pem"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/monstercameron/GoWebFrameWerks/rpc"
	"github.com/monstercameron/GoWebFrameWire/identity"
	wire "github.com/monstercameron/GoWebFrameWire/wire"
)

// TestOfficialMCPConformance runs official MCP server scenarios through a
// loopback TLS ingress. Set WIRE_MCP_CONFORMANCE=1 to run it; Node.js and npm
// are required. A Node preload adds a test bearer to requests because the
// conformance CLI has no option for caller Authorization headers. The ingress
// verifies that bearer before forwarding it to the MCP resource handler.
func TestOfficialMCPConformance(t *testing.T) {
	if os.Getenv("WIRE_MCP_CONFORMANCE") != "1" {
		t.Skip("set WIRE_MCP_CONFORMANCE=1 to run the official MCP conformance suite")
	}
	key := []byte("official-conformance-test-key-32bytes")
	const issuer = "https://issuer.example.test"
	var ingress *httptest.Server
	var next http.Handler
	var bearer string
	front := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		host, _, err := net.SplitHostPort(r.RemoteAddr)
		if err != nil || !net.ParseIP(host).IsLoopback() {
			http.Error(w, "loopback conformance access only", http.StatusForbidden)
			return
		}
		if authorization := r.Header.Get("Authorization"); authorization != "" && authorization != "Bearer "+bearer {
			w.Header().Set("WWW-Authenticate", `Bearer realm="conformance"`)
			http.Error(w, "invalid conformance bearer", http.StatusUnauthorized)
			return
		}
		next.ServeHTTP(w, r)
	})
	ingress = httptest.NewUnstartedServer(front)
	resourceURL := "https://" + ingress.Listener.Addr().String() + "/mcp"
	bearer = signResourceToken(t, key, resourceClaims{
		Issuer: issuer, Audience: []string{resourceURL}, Subject: "conformance-user",
		Tenant: "conformance-tenant", Client: "conformance-client", Grant: "conformance-grant",
		Scopes: []string{"conformance:read"}, Expiry: time.Now().Add(5 * time.Minute).Unix(),
	})
	endpoint, err := url.Parse(resourceURL)
	if err != nil {
		t.Fatal(err)
	}
	registry := rpc.NewRegistry()
	query := rpc.Query[struct{}, string](registry, "conformance.simple_text")
	server, err := wire.New(
		wire.WithRegistry(registry),
		wire.WithAuthenticator(resourceURL, signedResourceAuthenticator{key: key}),
		wire.WithProcedure(query, func(context.Context, struct{}) (string, error) {
			return "This is a simple text response for testing.", nil
		}, func(context.Context, identity.Principal) identity.Outcome { return identity.Allow() }),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := server.Shutdown(context.Background()); err != nil {
			t.Errorf("Wire shutdown: %v", err)
		}
	})
	adapter, err := New(server, ResourceConfig{
		URL: endpoint, ApplicationAudience: "https://" + ingress.Listener.Addr().String() + "/app",
		Issuers: []string{issuer}, Origins: []string{"https://" + ingress.Listener.Addr().String()},
		AllowMissingOrigin: true,
	}, WithQueryTool(query, "test_simple_text", "conformance:read", func(_ context.Context, input struct{}) (struct{}, error) { return input, nil }, func(_ context.Context, output string) (string, error) { return output, nil }))
	if err != nil {
		t.Fatal(err)
	}
	next = adapter.Handler()
	ingress.StartTLS()
	t.Cleanup(ingress.Close)

	caFile := filepath.Join(t.TempDir(), "ingress-ca.pem")
	certificate := ingress.Certificate()
	if err := os.WriteFile(caFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: certificate.Raw}), 0o600); err != nil {
		t.Fatal(err)
	}
	preloadPath := filepath.Join(t.TempDir(), "bearer.cjs")
	preload := `const originalFetch = globalThis.fetch;
globalThis.fetch = (input, init = {}) => {
  const url = input instanceof Request ? input.url : String(input);
  if (url.startsWith(process.env.WIRE_MCP_CONFORMANCE_URL)) {
    const headers = new Headers(input instanceof Request ? input.headers : undefined);
    new Headers(init.headers).forEach((value, key) => headers.set(key, value));
    headers.set('Authorization', 'Bearer ' + process.env.WIRE_MCP_CONFORMANCE_BEARER);
    init = {...init, headers};
  }
  return originalFetch(input, init);
};
`
	if err := os.WriteFile(preloadPath, []byte(preload), 0o600); err != nil {
		t.Fatal(err)
	}
	requestIngress := func(headers http.Header, body string) *http.Response {
		t.Helper()
		request, err := http.NewRequest(http.MethodPost, ingress.URL+"/mcp", strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		request.Header = headers.Clone()
		response, err := ingress.Client().Do(request)
		if err != nil {
			t.Fatal(err)
		}
		return response
	}
	challenge := requestIngress(http.Header{"Content-Type": {"application/json"}}, "{}")
	if challenge.StatusCode != http.StatusUnauthorized || !strings.Contains(challenge.Header.Get("WWW-Authenticate"), "resource_metadata=") {
		challenge.Body.Close()
		t.Fatalf("missing bearer response = %d %q, want 401 resource metadata challenge", challenge.StatusCode, challenge.Header.Get("WWW-Authenticate"))
	}
	challenge.Body.Close()
	invalidOriginHeaders := http.Header{
		"Content-Type":  {"application/json"},
		"Origin":        {"https://untrusted.example.test"},
		"Authorization": {"Bearer " + bearer},
	}
	invalidOrigin := requestIngress(invalidOriginHeaders, "{}")
	if invalidOrigin.StatusCode != http.StatusForbidden {
		invalidOrigin.Body.Close()
		t.Fatalf("invalid Origin status = %d, want 403", invalidOrigin.StatusCode)
	}
	invalidOrigin.Body.Close()
	unsupportedHeaders := http.Header{
		"Content-Type":         {"application/json"},
		"Authorization":        {"Bearer " + bearer},
		"MCP-Protocol-Version": {"2025-11-25"},
		"Mcp-Method":           {"server/discover"},
	}
	unsupported := requestIngress(unsupportedHeaders, discoverBody)
	if unsupported.StatusCode != http.StatusBadRequest {
		unsupported.Body.Close()
		t.Fatalf("unsupported revision status = %d, want 400", unsupported.StatusCode)
	}
	unsupported.Body.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	for _, scenario := range []string{"tools-list", "tools-call-simple-text"} {
		command := exec.CommandContext(ctx, "npx", "--yes", "@modelcontextprotocol/conformance@0.2.0", "server", "--url", ingress.URL+"/mcp", "--spec-version", "2026-07-28", "--scenario", scenario, "--timeout", "30000")
		command.Env = append(os.Environ(),
			"NODE_EXTRA_CA_CERTS="+caFile,
			"NODE_OPTIONS=--require="+preloadPath,
			"WIRE_MCP_CONFORMANCE_URL="+ingress.URL,
			"WIRE_MCP_CONFORMANCE_BEARER="+bearer,
		)
		output, err := command.CombinedOutput()
		if err != nil {
			t.Fatalf("MCP conformance v0.2.0 scenario %s failed: %v\n%s", scenario, err, output)
		}
		if !strings.Contains(string(output), "Passed:") || !strings.Contains(string(output), "0 failed") {
			t.Fatalf("MCP conformance scenario %s did not report a pass:\n%s", scenario, output)
		}
		t.Logf("official MCP conformance v0.2.0, spec 2026-07-28, scenario %s:\n%s", scenario, output)
	}
}
