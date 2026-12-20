package mcp

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"
)

func TestTransportDiscoverAndToolCallAcrossIndependentHandlers(t *testing.T) {
	newServer := func() *sdk.Server {
		server := sdk.NewServer(&sdk.Implementation{Name: "wire-test", Version: "1"}, &sdk.ServerOptions{SupportedProtocolVersions: []string{protocolVersion}})
		server.AddTool(&sdk.Tool{
			Name:        "greet",
			Description: "Returns a greeting.",
			InputSchema: json.RawMessage(`{"type":"object","properties":{"name":{"type":"string"}},"required":["name"]}`),
		}, func(_ context.Context, req *sdk.CallToolRequest) (*sdk.CallToolResult, error) {
			var args struct {
				Name string `json:"name"`
			}
			if err := json.Unmarshal(req.Params.Arguments, &args); err != nil {
				return nil, err
			}
			return &sdk.CallToolResult{Content: []sdk.Content{&sdk.TextContent{Text: "hello " + args.Name}}}, nil
		})
		return server
	}

	for i, handler := range []http.Handler{
		transport(func(*http.Request) *sdk.Server { return newServer() }),
		transport(func(*http.Request) *sdk.Server { return newServer() }),
	} {
		t.Run([]string{"handler-a", "handler-b"}[i], func(t *testing.T) {
			res := sendMCP(t, handler, "server/discover", "", `{"_meta":`+clientMeta+`}`)
			if res.Code != http.StatusOK {
				t.Fatalf("server/discover status = %d, want %d; body: %s", res.Code, http.StatusOK, res.Body.String())
			}
			if !strings.Contains(res.Body.String(), "wire-test") {
				t.Fatalf("server/discover body = %q, want server identity", res.Body.String())
			}

			res = sendMCP(t, handler, "tools/list", "", `{"_meta":`+clientMeta+`}`)
			if res.Code != http.StatusOK || !strings.Contains(res.Body.String(), `"name":"greet"`) {
				t.Fatalf("tools/list response = (%d, %q), want greet tool", res.Code, res.Body.String())
			}

			res = sendMCP(t, handler, "tools/call", "greet", `{"_meta":`+clientMeta+`,"name":"greet","arguments":{"name":"Ada"}}`)
			if res.Code != http.StatusOK || !strings.Contains(res.Body.String(), "hello Ada") {
				t.Fatalf("tools/call response = (%d, %q), want greeting", res.Code, res.Body.String())
			}
		})
	}
}

func TestTransportRejectsInvalidMirrorsAndLegacySessions(t *testing.T) {
	handler := transport(func(*http.Request) *sdk.Server {
		return sdk.NewServer(&sdk.Implementation{Name: "wire-test", Version: "1"}, &sdk.ServerOptions{SupportedProtocolVersions: []string{protocolVersion}})
	})
	tests := []struct {
		name    string
		version []string
		method  []string
		nameHdr []string
		session []string
		body    string
	}{
		{name: "missing version", method: []string{"server/discover"}, body: discoverBody},
		{name: "repeated version", version: []string{protocolVersion, protocolVersion}, method: []string{"server/discover"}, body: discoverBody},
		{name: "legacy version", version: []string{"2025-11-25"}, method: []string{"server/discover"}, body: discoverBody},
		{name: "missing method", version: []string{protocolVersion}, body: discoverBody},
		{name: "repeated method", version: []string{protocolVersion}, method: []string{"server/discover", "server/discover"}, body: discoverBody},
		{name: "method mirror mismatch", version: []string{protocolVersion}, method: []string{"tools/list"}, body: discoverBody},
		{name: "missing name", version: []string{protocolVersion}, method: []string{"tools/call"}, body: toolCallBody},
		{name: "name mirror mismatch", version: []string{protocolVersion}, method: []string{"tools/call"}, nameHdr: []string{"other"}, body: toolCallBody},
		{name: "repeated name", version: []string{protocolVersion}, method: []string{"tools/call"}, nameHdr: []string{"greet", "greet"}, body: toolCallBody},
		{name: "legacy session", version: []string{protocolVersion}, method: []string{"server/discover"}, session: []string{"old-session"}, body: discoverBody},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, "/mcp", strings.NewReader(tt.body))
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("Accept", "application/json, text/event-stream")
			for _, v := range tt.version {
				req.Header.Add("MCP-Protocol-Version", v)
			}
			for _, v := range tt.method {
				req.Header.Add("Mcp-Method", v)
			}
			for _, v := range tt.nameHdr {
				req.Header.Add("Mcp-Name", v)
			}
			for _, v := range tt.session {
				req.Header.Add("Mcp-Session-Id", v)
			}
			res := httptest.NewRecorder()
			handler.ServeHTTP(res, req)
			if len(tt.version) == 1 && tt.version[0] == protocolVersion && len(tt.session) == 0 {
				var response struct {
					Error struct {
						Code int `json:"code"`
					} `json:"error"`
				}
				if err := json.Unmarshal(res.Body.Bytes(), &response); err != nil || response.Error.Code != sdk.CodeHeaderMismatch {
					t.Fatalf("invalid mirror got %d %s, want HeaderMismatch", res.Code, res.Body.String())
				}
			}
			if res.Code != http.StatusBadRequest {
				t.Fatalf("status = %d, want %d; body: %s", res.Code, http.StatusBadRequest, res.Body.String())
			}
		})
	}
}

func TestTransportCapsRequestBody(t *testing.T) {
	handler := transport(func(*http.Request) *sdk.Server {
		return sdk.NewServer(&sdk.Implementation{Name: "wire-test", Version: "1"}, &sdk.ServerOptions{SupportedProtocolVersions: []string{protocolVersion}})
	})
	body := `{"jsonrpc":"2.0","id":1,"method":"server/discover","params":{}}` + strings.Repeat(" ", maxRequestBytes)
	req := httptest.NewRequest(http.MethodPost, "/mcp", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	req.Header.Set("MCP-Protocol-Version", protocolVersion)
	req.Header.Set("Mcp-Method", "server/discover")
	res := httptest.NewRecorder()
	handler.ServeHTTP(res, req)
	if res.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("status = %d, want %d; body: %s", res.Code, http.StatusRequestEntityTooLarge, res.Body.String())
	}
}

func sendMCP(t *testing.T, handler http.Handler, method, name, params string) *httptest.ResponseRecorder {
	t.Helper()
	body := `{"jsonrpc":"2.0","id":1,"method":"` + method + `","params":` + params + `}`
	req := httptest.NewRequest(http.MethodPost, "/mcp", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	req.Header.Set("MCP-Protocol-Version", protocolVersion)
	req.Header.Set("Mcp-Method", method)
	if name != "" {
		req.Header.Set("Mcp-Name", name)
	}
	res := httptest.NewRecorder()
	handler.ServeHTTP(res, req)
	return res
}

const (
	clientMeta   = `{"io.modelcontextprotocol/protocolVersion":"2026-07-28","io.modelcontextprotocol/clientInfo":{"name":"test-client","version":"1"},"io.modelcontextprotocol/clientCapabilities":{}}`
	discoverBody = `{"jsonrpc":"2.0","id":1,"method":"server/discover","params":{"_meta":` + clientMeta + `}}`
	toolCallBody = `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"_meta":` + clientMeta + `,"name":"greet","arguments":{}}}`
)
