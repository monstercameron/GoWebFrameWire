package mcp

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"
)

func TestStatelessURLInputRoundTrip(t *testing.T) {
	type result struct {
		Status string `json:"status"`
	}

	const requestState = "opaque-approval-reference"
	// This fixture tests the SDK handshake. Only an independent server-side
	// decision may release a pending request, never the client's echo.
	var confirmed atomic.Bool
	var executions atomic.Int32
	newServer := func() *sdk.Server {
		server := sdk.NewServer(&sdk.Implementation{Name: "wire-elicitation-test", Version: "1"}, &sdk.ServerOptions{
			SupportedProtocolVersions: []string{protocolVersion},
		})
		sdk.AddTool(server, &sdk.Tool{Name: "confirm_post"}, func(_ context.Context, req *sdk.CallToolRequest, _ struct{}) (*sdk.CallToolResult, result, error) {
			capabilities, ok := req.Params.Meta[sdk.MetaKeyClientCapabilities].(map[string]any)
			if !ok {
				return nil, result{}, errors.New("client capabilities unavailable")
			}
			elicitation, ok := capabilities["elicitation"].(map[string]any)
			if !ok {
				return nil, result{}, errors.New("client does not support URL elicitation")
			}
			if _, ok := elicitation["url"].(map[string]any); !ok {
				return nil, result{}, errors.New("client does not support URL elicitation")
			}

			if req.Params.RequestState == "" && len(req.Params.InputResponses) == 0 {
				return &sdk.CallToolResult{
					InputRequests: sdk.InputRequestMap{
						"approval": &sdk.ElicitParams{
							Mode:          "url",
							Message:       "Review and confirm this post.",
							URL:           "https://app.example.test/approve/opaque",
							ElicitationID: "approval-1",
						},
					},
					RequestState: requestState,
				}, result{}, nil
			}

			if req.Params.RequestState != requestState {
				return nil, result{}, errors.New("invalid continuation state")
			}
			response, ok := req.Params.InputResponses["approval"].(*sdk.ElicitResult)
			if len(req.Params.InputResponses) != 1 || !ok || response.Action != "accept" {
				return nil, result{}, errors.New("approval was not accepted")
			}
			if !confirmed.CompareAndSwap(true, false) {
				return nil, result{}, errors.New("no pending approval was confirmed")
			}
			executions.Add(1)
			return nil, result{Status: "accepted"}, nil
		})
		return server
	}
	handler := transport(func(*http.Request) *sdk.Server { return newServer() })

	t.Run("URL elicitation and accepted continuation", func(t *testing.T) {
		capabilities := map[string]any{"elicitation": map[string]any{"url": map[string]any{}}}
		first := sendElicitationCall(t, handler, 1, capabilities, "", nil)
		if first.Code != http.StatusOK {
			t.Fatalf("first call status = %d, want %d: %s", first.Code, http.StatusOK, first.Body.String())
		}
		var initial struct {
			Result struct {
				RequestState  string `json:"requestState"`
				InputRequests map[string]struct {
					Method string `json:"method"`
					Params struct {
						Mode          string `json:"mode"`
						URL           string `json:"url"`
						ElicitationID string `json:"elicitationId"`
					} `json:"params"`
				} `json:"inputRequests"`
				ResultType string `json:"resultType"`
			} `json:"result"`
		}
		if err := json.Unmarshal(first.Body.Bytes(), &initial); err != nil {
			t.Fatalf("decode initial result: %v; body: %s", err, first.Body.String())
		}
		approval, ok := initial.Result.InputRequests["approval"]
		if !ok || approval.Method != "elicitation/create" || approval.Params.Mode != "url" || approval.Params.URL != "https://app.example.test/approve/opaque" || approval.Params.ElicitationID != "approval-1" {
			t.Fatalf("URL input request = %+v, want URL elicitation/create", approval)
		}
		if initial.Result.RequestState != requestState || initial.Result.ResultType != "input_required" {
			t.Fatalf("initial result state/type = %q/%q, want opaque state/input_required", initial.Result.RequestState, initial.Result.ResultType)
		}
		if got := executions.Load(); got != 0 {
			t.Fatalf("executions after initial request = %d, want 0", got)
		}

		accepted := map[string]any{
			"approval": map[string]any{"action": "accept"},
		}
		unconfirmed := sendElicitationCall(t, handler, 2, capabilities, initial.Result.RequestState, accepted)
		if !strings.Contains(unconfirmed.Body.String(), `"isError":true`) || executions.Load() != 0 {
			t.Fatal("client echo alone released a pending request")
		}
		confirmed.Store(true)
		second := sendElicitationCall(t, handler, 5, capabilities, initial.Result.RequestState, accepted)
		if second.Code != http.StatusOK || !strings.Contains(second.Body.String(), `"status":"accepted"`) || !strings.Contains(second.Body.String(), `"resultType":"complete"`) {
			t.Fatalf("accepted continuation = (%d, %s), want completed accepted result", second.Code, second.Body.String())
		}
		duplicate := sendElicitationCall(t, handler, 6, capabilities, initial.Result.RequestState, accepted)
		if !strings.Contains(duplicate.Body.String(), `"isError":true`) {
			t.Fatal("second continuation reused a consumed confirmation")
		}
		if got := executions.Load(); got != 1 {
			t.Fatalf("executions after accepted continuation = %d, want 1", got)
		}
	})

	t.Run("unsupported URL capability", func(t *testing.T) {
		before := executions.Load()
		response := sendElicitationCall(t, handler, 3, map[string]any{}, "", nil)
		if response.Code != http.StatusOK || !strings.Contains(response.Body.String(), `"isError":true`) || !strings.Contains(response.Body.String(), "does not support URL elicitation") {
			t.Fatalf("unsupported capability response = (%d, %s), want tool error", response.Code, response.Body.String())
		}
		if got := executions.Load(); got != before {
			t.Fatalf("executions for unsupported capability = %d, want %d", got, before)
		}
	})

	t.Run("untrusted continuation state", func(t *testing.T) {
		before := executions.Load()
		accepted := map[string]any{"approval": map[string]any{"action": "accept"}}
		response := sendElicitationCall(t, handler, 4,
			map[string]any{"elicitation": map[string]any{"url": map[string]any{}}},
			"attacker-controlled-state", accepted)
		if response.Code != http.StatusOK || !strings.Contains(response.Body.String(), `"isError":true`) || !strings.Contains(response.Body.String(), "invalid continuation state") {
			t.Fatalf("untrusted continuation response = (%d, %s), want tool error", response.Code, response.Body.String())
		}
		if got := executions.Load(); got != before {
			t.Fatalf("executions for untrusted continuation = %d, want %d", got, before)
		}
	})
}

func sendElicitationCall(t *testing.T, handler http.Handler, id int, capabilities map[string]any, state string, responses map[string]any) *httptest.ResponseRecorder {
	t.Helper()
	meta := map[string]any{
		sdk.MetaKeyProtocolVersion: protocolVersion,
		sdk.MetaKeyClientInfo: map[string]string{
			"name":    "elicitation-fixture",
			"version": "1",
		},
		sdk.MetaKeyClientCapabilities: capabilities,
	}
	params := map[string]any{"_meta": meta, "name": "confirm_post", "arguments": map[string]any{}}
	if state != "" {
		params["requestState"] = state
	}
	if responses != nil {
		params["inputResponses"] = responses
	}
	body, err := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": id, "method": "tools/call", "params": params})
	if err != nil {
		t.Fatalf("marshal tool request: %v", err)
	}
	req := httptest.NewRequest(http.MethodPost, "/mcp", strings.NewReader(string(body)))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	req.Header.Set("MCP-Protocol-Version", protocolVersion)
	req.Header.Set("Mcp-Method", "tools/call")
	req.Header.Set("Mcp-Name", "confirm_post")
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, req)
	return response
}
