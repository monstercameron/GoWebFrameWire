package mcp

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/monstercameron/GoWebFrameWerks/rpc"
	wire "github.com/monstercameron/GoWebFrameWire"
	"github.com/monstercameron/GoWebFrameWire/identity"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"
)

func TestDelegatedHTTPQuery(t *testing.T) {
	type args struct {
		Feed string `json:"feed"`
	}
	type row struct{ Body, Private string }
	type result struct {
		Body string `json:"body"`
	}
	reg := rpc.NewRegistry()
	query := rpc.Query[args, row](reg, "feed.load")
	p := resourcePrincipal()
	p.Scopes = []string{"feed:read"}
	auth := &resourceAuthenticator{principal: p, outcome: identity.Allow()}
	var admitted, executed atomic.Int32
	s, err := wire.New(wire.WithAuthenticator(testResource, auth), wire.WithRegistry(reg),
		wire.WithProcedure(query, func(ctx context.Context, in args) (row, error) {
			executed.Add(1)
			user, ok := identity.From(ctx)
			if !ok || user.Subject != p.Subject || user.Tenant != p.Tenant || !user.Delegated {
				return row{}, identity.Deny("").Err()
			}
			return row{Body: "visible " + in.Feed, Private: "private-marker"}, nil
		}, func(ctx context.Context, user identity.Principal) identity.Outcome {
			admitted.Add(1)
			if user.GrantID != p.GrantID {
				return identity.Deny("")
			}
			return identity.Allow()
		}))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := s.Shutdown(context.Background()); err != nil {
			t.Error(err)
		}
	})
	endpoint, err := url.Parse(testResource)
	if err != nil {
		t.Fatal(err)
	}
	cfg := ResourceConfig{URL: endpoint, ApplicationAudience: "ordinary-app", Issuers: []string{p.Issuer}, AllowMissingOrigin: true}
	input := func(_ context.Context, in args) (args, error) { return in, nil }
	output := func(_ context.Context, out row) (result, error) { return result{Body: out.Body}, nil }
	foreign := rpc.Query[args, row](rpc.NewRegistry(), "feed.load")
	adapter, err := New(s, cfg,
		WithQueryTool(query, "feed_read", "feed:read", input, output),
		WithQueryTool(foreign, "foreign_feed", "feed:read", input, output),
	)
	if err != nil {
		t.Fatal(err)
	}
	call := func(method, name string, want int) string {
		t.Helper()
		params := map[string]any{"_meta": map[string]any{
			sdk.MetaKeyProtocolVersion:    protocolVersion,
			sdk.MetaKeyClientInfo:         map[string]string{"name": "fixture", "version": "1"},
			sdk.MetaKeyClientCapabilities: map[string]any{},
		}}
		if name != "" {
			params["name"] = name
			params["arguments"] = args{Feed: "posts"}
		}
		body, err := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": 1, "method": method, "params": params})
		if err != nil {
			t.Fatal(err)
		}
		req := httptest.NewRequest(http.MethodPost, testResource, bytes.NewReader(body))
		req.Header.Set("Authorization", "Bearer good-token")
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Accept", "application/json, text/event-stream")
		req.Header.Set("MCP-Protocol-Version", protocolVersion)
		req.Header.Set("Mcp-Method", method)
		if name != "" {
			req.Header.Set("Mcp-Name", name)
		}
		w := httptest.NewRecorder()
		adapter.Handler().ServeHTTP(w, req)
		if w.Code != want {
			t.Fatalf("%s got %d %s", method, w.Code, w.Body)
		}
		if strings.Contains(w.Body.String(), "private-marker") || strings.Contains(w.Body.String(), "good-token") {
			t.Fatal("sensitive data in tool response")
		}
		return w.Body.String()
	}
	if got := call("server/discover", "", http.StatusOK); !strings.Contains(got, "GoWebFrameWire") {
		t.Fatalf("missing server identity in %s", got)
	}
	if list := call("tools/list", "", http.StatusOK); !strings.Contains(list, "feed_read") {
		t.Fatalf("missing registered query in %s", list)
	}
	if got := call("tools/call", "feed_read", http.StatusOK); !strings.Contains(got, "visible posts") {
		t.Fatalf("query failed: %s", got)
	}
	if got := call("tools/call", "foreign_feed", http.StatusOK); !strings.Contains(got, "query tool failed") || strings.Contains(got, "feed.load") || strings.Contains(got, "visible posts") {
		t.Fatalf("foreign procedure got %s, want redacted error", got)
	}
	auth.principal.Scopes = nil
	if list := call("tools/list", "", http.StatusOK); strings.Contains(list, "feed_read") {
		t.Fatalf("unexpected tool in %s", list)
	}
	for _, name := range []string{"feed_read", "fw_drive", "fw_route_delete"} {
		want := http.StatusBadRequest
		if name == "feed_read" {
			want = http.StatusForbidden
		}
		if got := call("tools/call", name, want); strings.Contains(got, "visible posts") {
			t.Fatalf("unauthorized data from %s", name)
		}
	}
	if admitted.Load() != 1 || executed.Load() != 1 {
		t.Fatalf("got %d admissions and %d calls, want 1 each", admitted.Load(), executed.Load())
	}
}
