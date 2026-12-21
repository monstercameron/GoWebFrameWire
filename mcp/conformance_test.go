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
	wire "github.com/monstercameron/GoWebFrameWire"
	"github.com/monstercameron/GoWebFrameWire/identity"
)

// TestOfficialMCPConformance runs the official MCP server requirements suite
// through a loopback TLS ingress. Set WIRE_MCP_CONFORMANCE=1 to run it; Node.js
// and npm are required. The ingress supplies a short-lived signed test token
// because the conformance CLI has no option for caller Authorization headers.
func TestOfficialMCPConformance(t *testing.T) {
	if os.Getenv("WIRE_MCP_CONFORMANCE") != "1" {
		t.Skip("set WIRE_MCP_CONFORMANCE=1 to run the official MCP conformance suite")
	}
	key := []byte("official-conformance-test-key-32bytes")
	var ingress *httptest.Server
	var next http.Handler
	front := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		host, _, err := net.SplitHostPort(r.RemoteAddr)
		if err != nil || !net.ParseIP(host).IsLoopback() {
			http.Error(w, "loopback conformance access only", http.StatusForbidden)
			return
		}
		request := r.Clone(r.Context())
		request.Header = r.Header.Clone()
		request.Header.Set("Authorization", "Bearer "+signResourceToken(t, key, resourceClaims{
			Issuer: "https://issuer.example.test", Audience: []string{"https://" + ingress.Listener.Addr().String() + "/mcp"},
			Subject: "conformance-user", Tenant: "conformance-tenant", Client: "conformance-client",
			Grant: "conformance-grant", Scopes: []string{"conformance:read"}, Expiry: time.Now().Add(5 * time.Minute).Unix(),
		}))
		next.ServeHTTP(w, request)
	})
	ingress = httptest.NewUnstartedServer(front)
	resourceURL := "https://" + ingress.Listener.Addr().String() + "/mcp"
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
		Issuers: []string{"https://issuer.example.test"}, Origins: []string{"https://" + ingress.Listener.Addr().String()},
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
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	for _, scenario := range []string{"tools-list", "tools-call-simple-text"} {
		command := exec.CommandContext(ctx, "npx", "--yes", "@modelcontextprotocol/conformance@0.2.0", "server", "--url", ingress.URL+"/mcp", "--spec-version", "2026-07-28", "--scenario", scenario, "--timeout", "30000")
		command.Env = append(os.Environ(), "NODE_EXTRA_CA_CERTS="+caFile)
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
