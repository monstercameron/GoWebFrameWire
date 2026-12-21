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
	"github.com/monstercameron/GoWebFrameWire/identity"
	wire "github.com/monstercameron/GoWebFrameWire/wire"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"
)

func FuzzParseApprovalPageBase(f *testing.F) {
	for _, seed := range []string{"https://example.test/approve", "http://example.test", "https://example.test/a/../b", "https://user@example.test/", ""} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, raw string) {
		if len(raw) > 4096 {
			t.Skip()
		}
		u, err := parseApprovalPageBase(raw)
		if err == nil && (u == nil || u.Scheme != "https" || u.Host == "") {
			t.Fatalf("accepted invalid approval page base %#v", u)
		}
	})
}

type actionInput struct {
	Post string `json:"post"`
}

func TestDelegatedActionRequiresServerApproval(t *testing.T) {
	const reference = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
	const pageBase = "https://app.example.test/review"
	reg := rpc.NewRegistry()
	action := rpc.Action[actionInput, string](reg, "feed.post")
	var prepared, resumed, executed, admissions atomic.Int32
	var blocked atomic.Bool
	p := resourcePrincipal()
	p.Scopes = []string{"feed:write"}
	s, err := wire.New(wire.WithAuthenticator(testResource, &resourceAuthenticator{principal: p, outcome: identity.Allow()}), wire.WithRegistry(reg),
		wire.WithProcedure(action, func(ctx context.Context, in actionInput) (string, error) {
			executed.Add(1)
			ref, ok := ApprovalReference(ctx)
			if !ok || ref != reference {
				return "", identity.Deny("").Err()
			}
			return "private-marker:" + in.Post, nil
		}, func(context.Context, identity.Principal) identity.Outcome {
			admissions.Add(1)
			if blocked.Load() {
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
	resumeAllowed := atomic.Bool{}
	adapter, err := New(s, ResourceConfig{URL: endpoint, ApplicationAudience: "ordinary-app", Issuers: []string{p.Issuer}, AllowMissingOrigin: true},
		WithActionTool(action, "feed_post", "feed:write", pageBase, ActionBinding[actionInput]{
			Prepare: func(_ context.Context, in actionInput) (string, error) {
				prepared.Add(1)
				if in.Post != "hello" {
					t.Errorf("prepared input = %q, want exact application input", in.Post)
				}
				return reference, nil
			},
			Resume: func(_ context.Context, in actionInput, got string) error {
				resumed.Add(1)
				if in.Post != "hello" || got != reference {
					return identity.Deny("").Err()
				}
				if !resumeAllowed.Load() {
					return identity.Deny("").Err()
				}
				return nil
			},
		}, func(_ context.Context, args struct {
			Text string `json:"text"`
		}) (actionInput, error) {
			return actionInput{Post: args.Text}, nil
		}, func(_ context.Context, out string) (string, error) {
			return "posted " + strings.TrimPrefix(out, "private-marker:"), nil
		}),
	)
	if err != nil {
		t.Fatal(err)
	}

	capabilities := map[string]any{}
	call := func(id int, state string, response map[string]any) *httptest.ResponseRecorder {
		t.Helper()
		params := map[string]any{
			"_meta": map[string]any{
				sdk.MetaKeyProtocolVersion:    protocolVersion,
				sdk.MetaKeyClientInfo:         map[string]string{"name": "fixture", "version": "1"},
				sdk.MetaKeyClientCapabilities: capabilities,
			},
			"name": "feed_post", "arguments": map[string]string{"text": "hello"},
		}
		if state != "" {
			params["requestState"] = state
		}
		if response != nil {
			params["inputResponses"] = response
		}
		body, err := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": id, "method": "tools/call", "params": params})
		if err != nil {
			t.Fatal(err)
		}
		req := httptest.NewRequest(http.MethodPost, testResource, bytes.NewReader(body))
		req.Header.Set("Authorization", "Bearer good-token")
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Accept", "application/json, text/event-stream")
		req.Header.Set("MCP-Protocol-Version", protocolVersion)
		req.Header.Set("Mcp-Method", "tools/call")
		req.Header.Set("Mcp-Name", "feed_post")
		result := httptest.NewRecorder()
		adapter.Handler().ServeHTTP(result, req)
		return result
	}

	if unsupported := call(9, "", nil); !strings.Contains(unsupported.Body.String(), `"isError":true`) || prepared.Load() != 0 {
		t.Fatal("prepared an approval without URL elicitation support")
	}
	capabilities["elicitation"] = map[string]any{"url": map[string]any{}}
	blocked.Store(true)
	if denied := call(0, "", nil); !strings.Contains(denied.Body.String(), `"isError":true`) || prepared.Load() != 0 {
		t.Fatal("procedure denial did not prevent approval preparation")
	}
	blocked.Store(false)
	first := call(1, "", nil)
	if first.Code != http.StatusOK || !strings.Contains(first.Body.String(), `"resultType":"input_required"`) || !strings.Contains(first.Body.String(), `"url":"https://app.example.test/review/`+reference+`"`) {
		t.Fatalf("prepare response = (%d, %s), want URL input request", first.Code, first.Body.String())
	}
	if prepared.Load() != 1 || resumed.Load() != 0 || executed.Load() != 0 {
		t.Fatalf("after prepare: prepared/resumed/executed = %d/%d/%d, want 1/0/0", prepared.Load(), resumed.Load(), executed.Load())
	}
	accept := map[string]any{approvalInputKey: map[string]any{"action": "accept"}}
	tampered := call(2, "attacker-controlled-reference", accept)
	if !strings.Contains(tampered.Body.String(), `"isError":true`) || resumed.Load() != 0 || executed.Load() != 0 {
		t.Fatalf("tampered continuation = %s, resumed/executed = %d/%d", tampered.Body.String(), resumed.Load(), executed.Load())
	}
	declined := call(3, reference, map[string]any{approvalInputKey: map[string]any{"action": "decline"}})
	if !strings.Contains(declined.Body.String(), `"isError":true`) || resumed.Load() != 0 || executed.Load() != 0 {
		t.Fatalf("declined continuation = %s, resumed/executed = %d/%d", declined.Body.String(), resumed.Load(), executed.Load())
	}
	partial := call(4, reference, map[string]any{"other": map[string]any{"action": "accept"}})
	if !strings.Contains(partial.Body.String(), `"isError":true`) || resumed.Load() != 0 || executed.Load() != 0 {
		t.Fatalf("partial continuation = %s, resumed/executed = %d/%d", partial.Body.String(), resumed.Load(), executed.Load())
	}
	duplicate := call(5, reference, map[string]any{approvalInputKey: map[string]any{"action": "accept"}, "other": map[string]any{"action": "accept"}})
	if !strings.Contains(duplicate.Body.String(), `"isError":true`) || resumed.Load() != 0 || executed.Load() != 0 {
		t.Fatalf("extra continuation reply = %s, resumed/executed = %d/%d", duplicate.Body.String(), resumed.Load(), executed.Load())
	}
	denied := call(6, reference, accept)
	if !strings.Contains(denied.Body.String(), `"isError":true`) || executed.Load() != 0 {
		t.Fatalf("denied resume response = %s, execution count = %d", denied.Body.String(), executed.Load())
	}
	resumeAllowed.Store(true)
	blocked.Store(true)
	if denied := call(7, reference, accept); !strings.Contains(denied.Body.String(), `"isError":true`) || resumed.Load() != 1 || executed.Load() != 0 {
		t.Fatal("procedure denial did not prevent approval resumption")
	}
	blocked.Store(false)
	completed := call(8, reference, accept)
	if strings.Contains(completed.Body.String(), "private-marker") || admissions.Load() != 5 {
		t.Fatalf("expected projected result and five admissions, got %s and %d", completed.Body, admissions.Load())
	}
	if completed.Code != http.StatusOK || !strings.Contains(completed.Body.String(), `"posted hello"`) || !strings.Contains(completed.Body.String(), `"resultType":"complete"`) {
		t.Fatalf("approved resume = (%d, %s), want completed action", completed.Code, completed.Body.String())
	}
	if prepared.Load() != 1 || resumed.Load() != 2 || executed.Load() != 1 {
		t.Fatalf("final prepared/resumed/executed = %d/%d/%d, want 1/2/1", prepared.Load(), resumed.Load(), executed.Load())
	}
}

func TestActionToolRejectsTamperingAndInvalidSetup(t *testing.T) {
	if !validApprovalReference("AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA") || validApprovalReference("../approval") || validApprovalReference(strings.Repeat("a", 42)) {
		t.Fatal("approval reference validation accepted a non-canonical or unsafe path value")
	}
	for _, base := range []string{"http://app.example.test/review", "https://app.example.test/review/../admin", "https://app.example.test/review?next=x", "https://app.example.test/"} {
		if _, err := parseApprovalPageBase(base); err == nil {
			t.Errorf("parseApprovalPageBase(%q) error = nil, want validation error", base)
		}
	}
	if _, err := parseApprovalPageBase("https://app.example.test/review"); err != nil {
		t.Fatalf("valid approval page base: %v", err)
	}
}

func TestActionRegistrationRequiresExactBinding(t *testing.T) {
	reg := rpc.NewRegistry()
	proc := rpc.Action[actionInput, string](reg, "feed.post")
	foreign := rpc.Action[actionInput, string](rpc.NewRegistry(), proc.Name())
	handler := func(context.Context, actionInput) (string, error) { return "", nil }
	s, err := wire.New(wire.WithRegistry(reg),
		wire.WithAuthenticator(testResource, &resourceAuthenticator{principal: resourcePrincipal(), outcome: identity.Allow()}),
		wire.WithProcedure(proc, handler, func(context.Context, identity.Principal) identity.Outcome { return identity.Allow() }))
	if err != nil {
		t.Fatal(err)
	}
	public, err := wire.New(wire.WithRegistry(reg), wire.WithPublicProcedure(proc, handler))
	if err != nil {
		t.Fatal(err)
	}
	prepare := func(context.Context, actionInput) (string, error) { return "", nil }
	resume := func(context.Context, actionInput, string) error { return nil }
	binding := ActionBinding[actionInput]{Prepare: prepare, Resume: resume}
	for _, test := range []struct {
		name    string
		server  *wire.Server
		action  *rpc.ActionDef[actionInput, string]
		binding ActionBinding[actionInput]
	}{
		{"public", public, proc, binding},
		{"foreign", s, foreign, binding},
		{"missing preparation", s, proc, ActionBinding[actionInput]{Resume: resume}},
		{"missing resumption", s, proc, ActionBinding[actionInput]{Prepare: prepare}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := &config{wire: test.server}
			opt := WithActionTool(test.action, "feed_post", "feed:write", "https://app.example.test/review", test.binding,
				func(_ context.Context, in actionInput) (actionInput, error) { return in, nil },
				func(_ context.Context, out string) (string, error) { return out, nil })
			if err := opt(c); err == nil || len(c.tools) != 0 {
				t.Fatalf("registration returned %v and installed %d tools", err, len(c.tools))
			}
		})
	}
}
