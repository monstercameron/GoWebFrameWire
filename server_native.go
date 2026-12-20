//go:build !js || !wasm

package wire

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"sync"
	"time"

	"github.com/monstercameron/GoWebFrameWire/boundary"
	"github.com/monstercameron/GoWebFrameWire/internal/access"
	"github.com/monstercameron/GoWebFrameWire/internal/diagnostic"
	"github.com/monstercameron/GoWebFrameWire/tunnel"
)

// Option configures a single server before admission starts.
type Option func(*config) error

type config struct {
	rpcConfig
	bridge   *tunnel.Bridge
	health   healthConfig
	boundary func(http.Handler) http.Handler
	authConfig
	mapper ErrorMapper
	delay  time.Duration
	logger *slog.Logger
}

// WithTunnel mounts a private routed bridge at /_fw/grpc-ws inside Wrap.
// Each Server gets an independent proxy and drains it during Shutdown.
func WithTunnel(cfg tunnel.Config) Option {
	return func(c *config) error {
		if c.bridge != nil {
			return errors.New("wire: duplicate tunnel")
		}
		b, err := tunnel.New(cfg)
		if err != nil {
			return err
		}
		c.bridge = b
		return nil
	}
}

// WithDrainDelay keeps serving during the interval between withdrawing
// readiness and stopping admission. The default is zero.
func WithDrainDelay(d time.Duration) Option {
	return func(c *config) error {
		if d < 0 {
			return errors.New("wire: drainDelay must not be negative")
		}
		c.delay = d
		return nil
	}
}

// WithBoundary installs host, proxy and browser checks before authentication.
// Boundary denials carry request IDs and status in the server's access log.
// Choose this option or an outer boundary.New middleware, never both.
func WithBoundary(cfg boundary.Config) Option {
	return func(c *config) error {
		if c.boundary != nil {
			return errors.New("wire: duplicate HTTP boundary")
		}
		mw, err := boundary.New(cfg)
		if err != nil {
			return err
		}
		c.boundary = mw
		return nil
	}
}

// WithLogger sends request diagnostics to the supplied application logger.
// The caller owns its handler and any underlying writer.
func WithLogger(logger *slog.Logger) Option {
	return func(c *config) error {
		if logger == nil {
			return errors.New("wire: missing logger")
		}
		c.logger = logger
		return nil
	}
}

// Server owns HTTP admission and the lifetime of admitted requests. Construct
// it with New, then share it across handlers. Do not copy a Server.
type Server struct {
	logs            *diagnostic.Queue
	health          healthState
	cfg             config
	mu              sync.Mutex
	draining        bool
	stopped         bool
	requests        map[*request]struct{}
	admissionClosed chan struct{}
	idle            chan struct{}
}

type request struct{ cancel context.CancelFunc }

// New validates all options before accepting any requests. It opens no
// listeners. WithLogger starts a bounded diagnostic worker owned by Shutdown.
func New(opts ...Option) (*Server, error) {
	var c config
	for _, opt := range opts {
		if opt == nil {
			return nil, errors.New("wire: missing option")
		}
		if err := opt(&c); err != nil {
			return nil, err
		}
	}
	if (c.bridge != nil || c.delegator != nil || len(c.operations) != 0) && c.provider == nil {
		return nil, errors.New("wire: protected operations require an authenticator")
	}
	for op, limits := range c.limits {
		if c.operations[op] != nil {
			continue
		}
		if !c.procedures[op.Name()].public {
			return nil, errors.New("wire: limits require a declared operation")
		}
		if err := limits.validatePublic(c.audience); err != nil {
			return nil, err
		}
	}
	s := &Server{
		cfg:             c,
		requests:        make(map[*request]struct{}),
		admissionClosed: make(chan struct{}),
		idle:            make(chan struct{}),
	}
	if err := s.activate(); err != nil {
		return nil, err
	}
	if c.logger != nil {
		s.logs = diagnostic.New(c.logger, 256)
		s.cfg.logger = s.logs.Logger()
	}
	return s, nil
}

// Wrap adds admission, cancellation and recovery to next. A zero-value
// Server or a missing handler refuses requests without reading the body.
func (s *Server) Wrap(next http.Handler) http.Handler {
	if s == nil || s.idle == nil || next == nil {
		return http.HandlerFunc(unavailable)
	}
	if b := s.cfg.bridge; b != nil {
		fallback := next
		next = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != "/_fw/grpc-ws" {
				fallback.ServeHTTP(w, r)
				return
			}
			if _, err := s.principal(r.Context()); err != nil {
				s.writeError(w, r, err)
				return
			}
			b.ServeHTTP(w, r)
		})
	}
	next = s.earlyRPC(next)
	cookieHandler := boundary.CookieProtection(next)
	var dispatch http.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx := s.requestIdentity(r.Context(), r.Header)
		// Guard local actions even if a renderer omits SSROptions or
		// replaces the Werks SSR marker while resolving a HEAD request.
		if r.Method == http.MethodGet || r.Method == http.MethodHead {
			ctx = context.WithValue(ctx, readOnlyKey{}, true)
		}
		if s.verified(ctx) {
			access.Private(w)
			// Werks HTTP dispatch can be mounted without Protect. Enforce
			// the cookie boundary here, before the RPC decoder reads input.
			if a, ok := ctx.Value(authenticationKey{}).(*authentication); ok && a.cookie {
				cookieHandler.ServeHTTP(w, r.WithContext(ctx))
				return
			}
		}
		next.ServeHTTP(w, r.WithContext(ctx))
	})
	if s.cfg.boundary != nil {
		dispatch = s.cfg.boundary(dispatch)
	}
	handler := access.Wrap(dispatch, s.cfg.logger)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx, req := s.track(r.Context())
		if req == nil {
			unavailable(w, r)
			return
		}
		defer s.release(req)
		handler.ServeHTTP(w, r.WithContext(ctx))
	})
}

func (s *Server) track(ctx context.Context) (context.Context, *request) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopped {
		return ctx, nil
	}
	ctx, cancel := context.WithCancel(ctx)
	req := &request{cancel: cancel}
	s.requests[req] = struct{}{}
	return ctx, req
}

func unavailable(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	http.Error(w, http.StatusText(http.StatusServiceUnavailable), http.StatusServiceUnavailable)
}

func (s *Server) release(req *request) {
	req.cancel()
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.requests, req)
	if s.stopped && len(s.requests) == 0 {
		close(s.idle)
	}
}

// Draining reports withdrawal immediately, including the propagation delay.
func (s *Server) Draining() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.draining
}

// BeginDrain withdraws readiness, then stops admission after the propagation
// interval. Any caller's cancellation shortens the shared withdrawal period.
func (s *Server) BeginDrain(ctx context.Context) error {
	if s == nil || s.idle == nil {
		return errors.New("wire: uninitialized server")
	}
	s.mu.Lock()
	first := !s.draining
	s.draining = true
	stopped := s.stopped
	s.mu.Unlock()
	if stopped {
		return nil
	}
	var elapsed <-chan time.Time
	if first {
		if s.cfg.delay == 0 {
			s.stopAdmission()
			return ctx.Err()
		}
		timer := time.NewTimer(s.cfg.delay)
		defer timer.Stop()
		elapsed = timer.C
	}
	select {
	case <-ctx.Done():
		s.stopAdmission()
		return ctx.Err()
	case <-elapsed:
		s.stopAdmission()
		return nil
	case <-s.admissionClosed:
		return nil
	}
}

func (s *Server) stopAdmission() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopped {
		return
	}
	if s.cfg.bridge != nil {
		s.cfg.bridge.BeginDrain()
	}
	s.stopped = true
	close(s.admissionClosed)
	if len(s.requests) == 0 {
		close(s.idle)
	}
}

// Shutdown drains the server and waits for admitted requests. On deadline
// it cancels stragglers and returns the context error. A later call can
// wait for cleanup. The host still owns the HTTP server and listeners.
func (s *Server) Shutdown(ctx context.Context) error {
	err := s.BeginDrain(ctx)
	if s == nil || s.idle == nil {
		return err
	}
	if s.cfg.bridge != nil {
		if drainErr := s.cfg.bridge.Drain(ctx); drainErr != nil {
			err = errors.Join(err, drainErr)
		}
	}
	if err == nil {
		select {
		case <-s.idle:
			if s.logs != nil {
				return s.logs.Shutdown(ctx)
			}
			return nil
		case <-ctx.Done():
			err = ctx.Err()
		}
	}
	s.mu.Lock()
	remaining := make([]*request, 0, len(s.requests))
	for req := range s.requests {
		remaining = append(remaining, req)
	}
	s.mu.Unlock()
	for _, req := range remaining {
		req.cancel()
	}
	if s.logs != nil {
		return errors.Join(err, s.logs.Shutdown(ctx))
	}
	return err
}
