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
	mapper      ErrorMapper
	delay       time.Duration
	retry       time.Duration
	unavailable http.Handler
	accessLog   AccessLog
	panicPage   func(w http.ResponseWriter, r *http.Request, value any, stack []byte)
	logger      *slog.Logger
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

// WithRetryAfter sets the Retry-After value on refusals sent while draining or
// stopped. The value is rounded up to whole seconds, with a minimum of one. The
// default is the drain delay from WithDrainDelay. It rejects a zero or negative
// duration.
func WithRetryAfter(d time.Duration) Option {
	return func(c *config) error {
		if d <= 0 {
			return errors.New("wire: retryAfter must be positive")
		}
		c.retry = d
		return nil
	}
}

// WithUnavailable renders the refusal page for requests that admission does
// not take while draining or stopped. Before h runs, Wire sets Retry-After,
// Cache-Control: no-store and, for HTTP/1.x only, Connection: close. Any status
// h commits becomes 503. Refusals are not admitted, counted or access logged.
// A panic in h is logged without its value and answered with the plain 503. It
// rejects a nil handler.
func WithUnavailable(h http.Handler) Option {
	return func(c *config) error {
		if h == nil {
			return errors.New("wire: missing unavailable handler")
		}
		c.unavailable = h
		return nil
	}
}

// AccessLog shapes the completion record that Wrap writes once for each
// admitted request. It takes effect only with WithLogger. The record holds
// request_id, method, path (never the query), proto, status, duration_ms, bytes
// written, content_encoding when set, and trace and peer fields when known. The
// zero value logs at Info with no extra fields.
type AccessLog struct {
	// Level is the completion record level.
	Level slog.Level
	// Skip suppresses the record when it returns true. It runs once per admitted
	// request after the handler. A panic in Skip keeps the record.
	Skip func(r *http.Request, status int) bool
	// Fields adds attributes after the built-in fields. It runs once per admitted
	// request after the handler. A panic drops its attributes. Do not return
	// secrets, cookies, tokens, raw queries or payloads.
	Fields func(r *http.Request) []slog.Attr
}

// WithAccessLog configures the completion record. It rejects nothing: a nil
// Skip or Fields is ignored.
func WithAccessLog(l AccessLog) Option {
	return func(c *config) error {
		c.accessLog = l
		return nil
	}
}

// WithPanicHandler renders the application's page when a handler panics before
// its response is committed. The status defaults to 500 if the page writes
// without one. If the page panics or writes nothing, Wire sends a plain 500.
// After a commit, the page is not called and the connection is aborted.
//
// Wire never logs the panic value: the panic record carries only its type and
// a bounded stack. Do not write value to the client or to logs unless it is
// known to be safe. It rejects a nil handler.
func WithPanicHandler(fn func(w http.ResponseWriter, r *http.Request, value any, stack []byte)) Option {
	return func(c *config) error {
		if fn == nil {
			return errors.New("wire: missing panic handler")
		}
		c.panicPage = fn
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
	refuse          *refusal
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
	s.refuse = newRefusal(c.retry, c.delay, c.unavailable, s.cfg.logger)
	return s, nil
}

// Wrap adds admission, cancellation and recovery to next. A zero-value
// Server or a missing handler refuses requests without reading the body.
//
// Nested Wrap calls of the same Server are safe. The outer Wrap admits,
// tracks and logs the request once, and an inner Wrap of that Server only runs
// the authentication, boundary and CSRF checks before its next handler. Wraps
// of different Servers each admit and log the request.
func (s *Server) Wrap(next http.Handler) http.Handler {
	fail := &zeroRefusal
	if s != nil && s.refuse != nil {
		fail = s.refuse
	}
	if s == nil || s.idle == nil || next == nil {
		return http.HandlerFunc(fail.serve)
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
	// core runs authentication, boundary and CSRF checks without admission or
	// access records. A nested Wrap of this Server uses it directly.
	core := dispatch
	handler := access.WrapWith(core, access.Options{
		Logger: s.cfg.logger,
		Level:  s.cfg.accessLog.Level,
		Skip:   s.cfg.accessLog.Skip,
		Fields: s.cfg.accessLog.Fields,
		Panic:  s.cfg.panicPage,
	})
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if served, _ := r.Context().Value(servedKey{}).(*Server); served == s {
			// The outer Wrap of this Server already admitted, tracked and
			// logged the request. Security checks still run in core.
			core.ServeHTTP(w, r)
			return
		}
		ctx, req := s.track(r.Context())
		if req == nil {
			fail.serve(w, r)
			return
		}
		defer s.release(req)
		ctx = context.WithValue(ctx, servedKey{}, s)
		handler.ServeHTTP(w, r.WithContext(ctx))
	})
}

// servedKey marks a request admitted by a Server, so a nested Wrap of the same
// Server does not admit or log it a second time.
type servedKey struct{}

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

func (s *Server) release(req *request) {
	req.cancel()
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.requests, req)
	if s.stopped && len(s.requests) == 0 {
		close(s.idle)
	}
}

// DroppedLogs reports diagnostic records dropped because the log queue was full
// or had shut down. It returns zero when no logger is configured. It is safe on
// a nil or zero-value Server.
func (s *Server) DroppedLogs() uint64 {
	if s == nil || s.logs == nil {
		return 0
	}
	return s.logs.Dropped()
}

// RevokeSession closes every tunnel that WithTunnel opened for one grant
// revision and cancels its calls. Call it after the authoritative session store
// commits logout or rotation. It does nothing without WithTunnel.
func (s *Server) RevokeSession(grantID string, revision uint64) {
	if s != nil && s.cfg.bridge != nil {
		s.cfg.bridge.RevokeSession(grantID, revision)
	}
}

// Draining reports withdrawal immediately, including the propagation delay.
func (s *Server) Draining() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.draining
}

// BeginDrain withdraws readiness, then blocks until the drain delay set by
// WithDrainDelay elapses, ctx ends, or admission is already closed. It then
// stops admission and returns nil, or ctx.Err() if ctx ended first. With a zero
// delay it stops admission and returns at once.
//
// Draining reports true before BeginDrain waits, so readiness is withdrawn
// while the call blocks. To do other shutdown work in parallel, such as closing
// an HTTP/3 listener or stopping background jobs, run BeginDrain in a goroutine.
// Any caller's cancellation shortens the shared withdrawal period for all
// concurrent callers.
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

// Shutdown drains the server and waits for admitted requests. It calls
// BeginDrain first, so it blocks for the drain delay before it waits for
// requests. On deadline it cancels stragglers and returns the context error. A
// later call can wait for cleanup. The host still owns the HTTP server and
// listeners.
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
