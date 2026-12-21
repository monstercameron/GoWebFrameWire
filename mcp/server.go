// Package mcp exposes explicitly selected Wire procedures through the official
// MCP Go SDK. Use a dedicated bearer-only Wire server with the same application
// procedures and policies, and mount its handler outside cookie authentication.
package mcp

import (
	"errors"
	"net/http"
	"slices"

	"github.com/monstercameron/GoWebFrameWire/identity"
	wire "github.com/monstercameron/GoWebFrameWire/wire"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"
)

// Server holds an immutable set of opt-in tools and their HTTP resource.
type Server struct{ handler http.Handler }

// Handler serves protected resource metadata and stateless MCP requests.
func (s *Server) Handler() http.Handler { return s.handler }

// Option declares one tool during construction.
type Option func(*config) error

type config struct {
	wire  *wire.Server
	tools map[string]tool
}

type tool struct {
	scope   string
	install func(*sdk.Server) error
}

// New validates all registrations before serving. The caller owns the dedicated
// Wire server and must configure its authenticator for the exact resource URL.
// Each request gets only the tools granted to the current delegated identity.
func New(s *wire.Server, resource ResourceConfig, opts ...Option) (*Server, error) {
	if s == nil {
		return nil, errors.New("mcp: missing Wire server")
	}
	c := &config{wire: s, tools: make(map[string]tool)}
	for _, opt := range opts {
		if opt == nil {
			return nil, errors.New("mcp: nil option")
		}
		if err := opt(c); err != nil {
			return nil, err
		}
	}
	if _, err := c.serverFor(nil); err != nil {
		return nil, err
	}
	protocol := transport(func(r *http.Request) *sdk.Server {
		p, ok := identity.From(r.Context())
		if !ok || !p.Delegated {
			return nil
		}
		server, err := c.serverFor(&p)
		if err != nil {
			return nil
		}
		return server
	})
	h, err := protect(resource, s, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// A mirror may deny a request early. It never authorizes a call.
		// The SDK verifies the body and the tool checks scope again.
		names := r.Header.Values("Mcp-Name")
		if r.Method == http.MethodPost && r.Header.Get("Mcp-Method") == "tools/call" && len(names) == 1 {
			p, verified := identity.From(r.Context())
			if t, known := c.tools[names[0]]; known && (!verified || !slices.Contains(p.Scopes, t.scope)) {
				w.Header().Set("WWW-Authenticate", `Bearer error="insufficient_scope"`)
				http.Error(w, "insufficient scope", http.StatusForbidden)
				return
			}
		}
		protocol.ServeHTTP(w, r)
	}))
	if err != nil {
		return nil, err
	}
	return &Server{handler: h}, nil
}

// A nil principal is reserved for startup validation of every tool schema.
func (c *config) serverFor(p *identity.Principal) (registered *sdk.Server, err error) {
	// AddTool reports invalid Go schemas with a panic during registration.
	defer func() {
		if recover() != nil {
			registered = nil
			err = errors.New("mcp: invalid tool schema")
		}
	}()
	server := sdk.NewServer(&sdk.Implementation{Name: "GoWebFrameWire", Version: "1"}, &sdk.ServerOptions{SupportedProtocolVersions: []string{protocolVersion}})
	for _, tool := range c.tools {
		if p != nil && !slices.Contains(p.Scopes, tool.scope) {
			continue
		}
		if err := tool.install(server); err != nil {
			return nil, err
		}
	}
	return server, nil
}
