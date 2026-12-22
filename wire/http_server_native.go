//go:build !js || !wasm

package wire

import (
	"errors"
	"net/http"
	"time"
)

const (
	defaultReadHeaderTimeout = 10 * time.Second
	defaultReadTimeout       = 60 * time.Second
	defaultIdleTimeout       = 90 * time.Second
	defaultMaxHeaderBytes    = 1 << 20
)

// HTTPServerTimeouts configures the HTTP server timeouts used by NewHTTPServer.
// ReadHeaderTimeout must be positive. ReadTimeout, WriteTimeout, and IdleTimeout
// may be zero to disable that timeout. A zero WriteTimeout preserves SSE and
// other long-lived streaming responses.
type HTTPServerTimeouts struct {
	ReadHeaderTimeout time.Duration
	ReadTimeout       time.Duration
	WriteTimeout      time.Duration
	IdleTimeout       time.Duration
}

// NewHTTPServer returns an unstarted HTTP server with bounded header and body
// reads, idle connections, and header size. It uses a zero WriteTimeout so SSE,
// WebSocket upgrades, and other long-lived responses are not cut off. Call
// Shutdown with a context carrying the desired drain deadline.
func NewHTTPServer(addr string, handler http.Handler) (*http.Server, error) {
	if handler == nil {
		return nil, errors.New("wire: HTTP server handler is nil")
	}
	return &http.Server{
		Addr:              addr,
		Handler:           handler,
		ReadHeaderTimeout: defaultReadHeaderTimeout,
		ReadTimeout:       defaultReadTimeout,
		IdleTimeout:       defaultIdleTimeout,
		MaxHeaderBytes:    defaultMaxHeaderBytes,
	}, nil
}

// ConfigureHTTPServerTimeouts applies validated timeout overrides to a server
// returned by NewHTTPServer. Zero disables the corresponding timeout except
// ReadHeaderTimeout, which must remain positive to bound slow headers.
func ConfigureHTTPServerTimeouts(server *http.Server, timeouts HTTPServerTimeouts) error {
	if server == nil {
		return errors.New("wire: HTTP server is nil")
	}
	if timeouts.ReadHeaderTimeout <= 0 || timeouts.ReadTimeout < 0 || timeouts.WriteTimeout < 0 || timeouts.IdleTimeout < 0 {
		return errors.New("wire: invalid HTTP server timeouts")
	}
	server.ReadHeaderTimeout = timeouts.ReadHeaderTimeout
	server.ReadTimeout = timeouts.ReadTimeout
	server.WriteTimeout = timeouts.WriteTimeout
	server.IdleTimeout = timeouts.IdleTimeout
	return nil
}
