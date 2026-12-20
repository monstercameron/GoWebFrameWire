package mcp

import (
	"net/http"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"
)

const (
	protocolVersion = "2026-07-28"
	maxRequestBytes = 1 << 20
)

// transport serves the pinned stateless Streamable HTTP revision. Request
// framing and mirror validation stay in the official SDK.
func transport(serverFor func(*http.Request) *sdk.Server) http.Handler {
	protocol := sdk.NewStreamableHTTPHandler(serverFor, &sdk.StreamableHTTPOptions{
		Stateless:           true,
		JSONResponse:        true,
		MaxRequestBodyBytes: maxRequestBytes,
	})

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if len(r.Header.Values("Mcp-Session-Id")) != 0 {
			http.Error(w, "sessions are not supported", http.StatusBadRequest)
			return
		}
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", http.MethodPost)
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		versions := r.Header.Values("MCP-Protocol-Version")
		if len(versions) != 1 || versions[0] != protocolVersion {
			http.Error(w, "invalid MCP protocol version", http.StatusBadRequest)
			return
		}
		// The SDK checks singleton method/name mirrors against the decoded
		// message and emits a JSON-RPC HeaderMismatch with the request ID.
		protocol.ServeHTTP(w, r)
	})
}
