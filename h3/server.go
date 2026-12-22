// Package h3 serves HTTP/3 for Wire over quic-go. Wire's HTTP3Server interface
// is structural, so this package does not import Wire. Pass a *Server to
// wire.Listen.HTTP3.
package h3

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/quic-go/quic-go"
	"github.com/quic-go/quic-go/http3"
)

type config struct {
	idleTimeout time.Duration
}

// Option configures a Server before it serves.
type Option func(*config)

// WithIdleTimeout sets the QUIC idle timeout. A non-positive duration keeps the
// quic-go default.
func WithIdleTimeout(d time.Duration) Option {
	return func(c *config) {
		if d > 0 {
			c.idleTimeout = d
		}
	}
}

// Server serves HTTP/3 on one packet connection at a time. Early data (0-RTT)
// is always off, so replayable requests cannot arrive before the handshake
// completes. Shutdown finishes in-flight requests, sends GOAWAY and closes
// connections when its context ends. A Server must be created with New.
type Server struct {
	cfg config

	mu     sync.Mutex
	closed bool
	srv    *http3.Server
}

// New returns a Server with the given options.
func New(opts ...Option) *Server {
	var c config
	for _, opt := range opts {
		if opt != nil {
			opt(&c)
		}
	}
	return &Server{cfg: c}
}

// Serve handles HTTP/3 requests for h on conn until Shutdown is called. The
// tlsConfig supplies certificates. Serve sets the h3 ALPN itself. It returns
// http.ErrServerClosed after Shutdown. Serve does not close conn.
func (s *Server) Serve(conn net.PacketConn, tlsConfig *tls.Config, h http.Handler) error {
	if conn == nil {
		return errors.New("h3: missing packet connection")
	}
	if tlsConfig == nil {
		return errors.New("h3: missing TLS config")
	}
	if h == nil {
		return errors.New("h3: missing handler")
	}
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return http.ErrServerClosed
	}
	hs := &http3.Server{
		Handler:    h,
		TLSConfig:  http3.ConfigureTLSConfig(tlsConfig),
		QUICConfig: s.quicConfig(),
	}
	s.srv = hs
	s.mu.Unlock()

	err := hs.Serve(conn)
	if errors.Is(err, http.ErrServerClosed) {
		return http.ErrServerClosed
	}
	return err
}

// Shutdown stops accepting connections, sends GOAWAY and waits for in-flight
// requests until ctx ends. Then it closes the remaining connections and returns
// ctx.Err(). A Shutdown before Serve makes Serve return http.ErrServerClosed.
func (s *Server) Shutdown(ctx context.Context) error {
	s.mu.Lock()
	s.closed = true
	hs := s.srv
	s.mu.Unlock()
	if hs == nil {
		return nil
	}
	return hs.Shutdown(ctx)
}

func (s *Server) quicConfig() *quic.Config {
	return &quic.Config{
		Allow0RTT:      false,
		MaxIdleTimeout: s.cfg.idleTimeout,
	}
}
