package mcp

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/monstercameron/GoWebFrameWerks/rpc"
	"github.com/monstercameron/GoWebFrameWire/identity"
	wire "github.com/monstercameron/GoWebFrameWire/wire"
)

func TestWithQueryToolValidatesAndRegisters(t *testing.T) {
	contract := rpc.NewRegistry()
	query := rpc.Query[int, string](contract, "feed.read")
	handler := func(_ context.Context, n int) (string, error) { return "feed", nil }
	srv, err := wire.New(wire.WithRegistry(contract),
		wire.WithAuthenticator(testResource, &resourceAuthenticator{principal: resourcePrincipal(), outcome: identity.Allow()}),
		wire.WithProcedure(query, handler, func(context.Context, identity.Principal) identity.Outcome { return identity.Allow() }))
	if err != nil {
		t.Fatal(err)
	}

	input := func(_ context.Context, args struct{ Limit int }) (int, error) { return args.Limit, nil }
	output := func(_ context.Context, result string) (struct{ Value string }, error) {
		return struct{ Value string }{Value: result}, nil
	}
	public, err := wire.New(wire.WithRegistry(contract), wire.WithPublicProcedure(query, handler))
	if err != nil {
		t.Fatal(err)
	}
	if err := WithQueryTool(query, "feed_search", "feed:read", input, output)(&config{wire: public}); err == nil {
		t.Fatal("registered public procedure as delegated tool")
	}
	c := &config{wire: srv}
	if err := WithQueryTool(query, "feed_search", "feed:read", input, output)(c); err != nil {
		t.Fatalf("WithQueryTool() error = %v, want nil", err)
	}
	registered, ok := c.tools["feed_search"]
	if !ok || registered.scope != "feed:read" || registered.install == nil {
		t.Fatalf("registered tool = %+v, want feed_search with feed:read scope and installer", registered)
	}
	if _, err := c.serverFor(nil); err != nil {
		t.Fatalf("serverFor() error = %v, want schema installation success", err)
	}

	cases := []struct {
		name string
		opt  Option
	}{
		{name: "reserved alias", opt: WithQueryTool(query, "fw_internal", "feed:read", input, output)},
		{name: "duplicate alias", opt: WithQueryTool(query, "feed_search", "other:read", input, output)},
		{name: "nil query", opt: WithQueryTool[int, int, string, string](nil, "another", "feed:read", func(_ context.Context, n int) (int, error) { return n, nil }, func(_ context.Context, s string) (string, error) { return s, nil })},
		{name: "nil input projection", opt: WithQueryTool[int, int, string, string](query, "another", "feed:read", nil, func(_ context.Context, s string) (string, error) { return s, nil })},
		{name: "nil output projection", opt: WithQueryTool[int, int, string, string](query, "another", "feed:read", func(_ context.Context, n int) (int, error) { return n, nil }, nil)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.opt(c); err == nil {
				t.Fatal("option error = nil, want validation error")
			}
		})
	}
	if _, exists := c.tools["another"]; exists {
		t.Fatal("failed option changed the tool registry")
	}
}

func TestWithQueryToolRequiresBinding(t *testing.T) {
	c := &config{wire: &wire.Server{}}
	err := WithQueryTool[int, int, int, int](nil, "tool", "scope", nil, nil)(c)
	if err == nil {
		t.Fatal("WithQueryTool() error = nil, want missing binding error")
	}
}

func TestQueryToolScopeAndSafeErrors(t *testing.T) {
	p := identity.Principal{Scopes: []string{"feed:read", "posts:read"}, Delegated: true}
	if !hasScope(p, "posts:read") || hasScope(p, "posts:write") {
		t.Fatal("hasScope() did not match only the exact declared scope")
	}
	if got := safeToolError(context.Background(), errors.New("private backend detail")).Error(); got != "tool failed" {
		t.Fatalf("safeToolError() = %q, want redacted error", got)
	}
	if got := safeToolError(context.Background(), fmt.Errorf("private backend detail: %w", context.Canceled)); got != context.Canceled {
		t.Fatalf("wrapped cancellation got %v, want only context.Canceled", got)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if !errors.Is(safeToolError(ctx, errors.New("private backend detail")), context.Canceled) {
		t.Fatal("safeToolError() did not preserve cancellation")
	}
	if !errors.Is(safeToolError(context.Background(), context.DeadlineExceeded), context.DeadlineExceeded) {
		t.Fatal("safeToolError() did not preserve downstream deadline")
	}
}

func TestQueryToolResultLimit(t *testing.T) {
	if err := checkResult(context.Background(), struct {
		Value string `json:"value"`
	}{Value: strings.Repeat("x", maxToolResultBytes-32)}); err != nil {
		t.Fatalf("checkResult() for bounded value = %v, want nil", err)
	}
	if err := checkResult(context.Background(), struct {
		Value string `json:"value"`
	}{Value: strings.Repeat("x", maxToolResultBytes)}); err == nil {
		t.Fatal("checkResult() for oversized value = nil, want limit error")
	}
}
