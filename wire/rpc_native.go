//go:build !js || !wasm

package wire

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync/atomic"

	"github.com/monstercameron/GoWebFrameWerks/app"
	"github.com/monstercameron/GoWebFrameWerks/fwerr"
	"github.com/monstercameron/GoWebFrameWerks/rpc"
	"github.com/monstercameron/GoWebFrameWire/identity"
)

// Unary ties the input and output of a Werks query or action to its handler.
// Call provides the type relationship missing from the marker methods alone.
type Unary[In, Out any] interface {
	rpc.Procedure[In, Out]
	Call(context.Context, In) (Out, error)
}

type rpcConfig struct {
	activeSSE  *atomic.Int64
	metrics    *rpc.MetricsRegistry
	contract   *rpc.Registry
	procedures map[string]procedure
	binding    *rpc.Binding
}

type procedure struct {
	declaration interface{ Name() string }
	install     func(*rpc.Binding) http.Handler
	form        http.Handler
	early       bool
	stream      bool
	op          identity.Operation
	public      bool
}

// WithRPCMetrics records completed Werks dispatches in a caller-owned registry.
// Use a separate registry per server. Protect any exported metrics endpoint.
func WithRPCMetrics(m *rpc.MetricsRegistry) Option {
	return func(c *config) error {
		if m == nil || c.metrics != nil {
			return errors.New("wire: missing or duplicate RPC metrics registry")
		}
		c.metrics = m
		return nil
	}
}

// measuredDispatch lets Werks finish its counters before its outer recovery
// boundary sees a panic. v1.14.2 decrements in-flight only on normal return.
func measuredDispatch(m *rpc.MetricsRegistry) rpc.Middleware {
	measure := m.Middleware()
	return func(next rpc.HandlerFunc) rpc.HandlerFunc {
		return func(ctx context.Context, call *rpc.Call, in any) (any, error) {
			var failure any
			wrapped := measure(func(ctx context.Context, call *rpc.Call, in any) (out any, err error) {
				defer func() {
					if p := recover(); p != nil {
						failure = p
						err = errors.New("wire: RPC handler panic")
					}
				}()
				return next(ctx, call, in)
			})
			out, err := wrapped(ctx, call, in)
			if failure != nil {
				panic(failure)
			}
			return out, err
		}
	}
}

// WithRegistry selects the shared declarations for this instance. New stages
// all handlers on a fresh binding and publishes it only after validation.
func WithRegistry(contract *rpc.Registry) Option {
	return func(c *config) error {
		if contract == nil || c.contract != nil {
			return errors.New("wire: missing or duplicate RPC registry")
		}
		c.contract = contract
		return nil
	}
}

// WithProcedure registers a protected query or action. Its name is also its
// operation name for Protect and WithLimits. Check resources in the handler.
func WithProcedure[In, Out any](proc Unary[In, Out], handler func(context.Context, In) (Out, error), check Admission) Option {
	return registerProcedure(proc, handler, check, false)
}

// WithPublicProcedure registers an explicitly anonymous query or action.
// The handler receives no principal even when the visitor is signed in.
func WithPublicProcedure[In, Out any](proc Unary[In, Out], handler func(context.Context, In) (Out, error)) Option {
	return registerProcedure(proc, handler, nil, true)
}

func registerProcedure[In, Out any](proc Unary[In, Out], handler func(context.Context, In) (Out, error), check Admission, public bool) Option {
	return func(c *config) error {
		if handler == nil || (!public && check == nil) {
			return errors.New("wire: missing RPC handler or admission")
		}
		name := unaryName(proc)
		if err := c.register(name, check, public, false, func(b *rpc.Binding) http.Handler {
			rpc.Handle(b, proc, handler)
			return nil
		}); err != nil {
			return err
		}
		p := c.procedures[name]
		p.declaration = proc
		c.procedures[name] = p
		return nil
	}
}

// Only concrete Werks declarations can identify a binding. Embedded markers
// cannot substitute another name or an incomparable value.
func unaryName[In, Out any](proc Unary[In, Out]) string {
	switch p := proc.(type) {
	case *rpc.QueryDef[In, Out]:
		if p != nil && *p != (rpc.QueryDef[In, Out]{}) {
			return p.Name()
		}
	case *rpc.ActionDef[In, Out]:
		if p != nil && *p != (rpc.ActionDef[In, Out]{}) {
			return p.Name()
		}
	}
	return ""
}

// BindAdmission binds synchronous adapter work to a registered protected
// procedure. Each call checks the server identity, admission policy and limits
// before running the callback. The callback may invoke the same procedure once
// via rpc.Invoke with the supplied context without a second charge. Subsequent
// invocations check admission again. Keep resource checks in the service.
//
// Do not retain the callback context or hold admission across a human review.
// Bind once at startup and call separately for preparation and resumption.
func BindAdmission[In, Out any](s *Server, proc Unary[In, Out]) (func(context.Context, func(context.Context) error) error, error) {
	name := unaryName(proc)
	if s == nil || name == "" || !s.Binding().Active() {
		return nil, errors.New("wire: expected an active protected procedure")
	}
	p, ok := s.cfg.procedures[name]
	if !ok || p.public || p.declaration != proc {
		return nil, errors.New("wire: protected procedure does not match this server")
	}
	return func(ctx context.Context, run func(context.Context) error) error {
		if ctx == nil || run == nil {
			return errors.New("wire: admission requires a context and callback")
		}
		if readOnly(ctx) {
			if _, action := proc.(*rpc.ActionDef[In, Out]); action {
				return identity.Deny("").Err()
			}
		}
		ctx, req := s.track(ctx)
		if req == nil {
			return identity.Unavailable().Err()
		}
		defer s.release(req)
		ctx, release, err := s.admit(ctx, p.op)
		if err != nil {
			return err
		}
		defer release()
		auth, _ := ctx.Value(authenticationKey{}).(*authentication)
		route := &routeAdmission{op: p.op, auth: auth}
		defer route.used.Store(true)
		return run(context.WithValue(ctx, admissionKey{}, route))
	}, nil
}

// register stores declarations on the new config. Nothing mutable is shared
// between two servers constructed with the same options.
func (c *config) register(name string, check Admission, public, early bool, install func(*rpc.Binding) http.Handler) error {
	op, err := identity.NewOperation(name)
	if err != nil {
		return errors.New("wire: invalid RPC declaration")
	}
	if _, ok := c.procedures[name]; ok {
		return errors.New("wire: duplicate RPC procedure")
	}
	if !public {
		if err := WithOperation(op, check)(c); err != nil {
			return err
		}
	}
	if c.procedures == nil {
		c.procedures = make(map[string]procedure)
	}
	c.procedures[name] = procedure{op: op, public: public, early: early, install: install}
	return nil
}

// Binding returns the activated Werks binding, or nil without WithRegistry.
// Pass the binding to rpc.Invoke. Treat its dispatch registry as read-only.
func (s *Server) Binding() *rpc.Binding { return s.cfg.binding }

// SSROptions connects app.New to this server's active RPC binding. Install
// these options before application setup hooks. Render calls are read-only,
// including HEAD and deferred chunks. Without a registry it returns nil.
func (s *Server) SSROptions() []app.Option {
	if s == nil || s.Binding() == nil {
		return nil
	}
	b := s.Binding()
	return []app.Option{
		app.WithRPC(b.RPCRegistry()),
		app.WithSetup(func(ctx context.Context) context.Context {
			// Werks v1.14.2 installs the registry without its binding and
			// marks only GET as SSR. Restore the binding in read-only mode.
			// Identity and peer are already on ctx. Never copy credentials.
			r := &http.Request{Method: http.MethodGet, Header: make(http.Header)}
			r.Header.Set(app.HeaderFWRequestID, app.RequestIDFromContext(ctx))
			return rpc.WithSSRDispatch(ctx, b, r)
		}),
	}
}

type readOnlyKey struct{}

func readOnly(ctx context.Context) bool {
	return rpc.IsSSR(ctx) || ctx.Value(readOnlyKey{}) == true
}

func (s *Server) activate() (err error) {
	if s.cfg.contract == nil {
		if s.cfg.metrics != nil {
			return errors.New("wire: RPC metrics require a registry")
		}
		if len(s.cfg.procedures) > 0 {
			return errors.New("wire: procedures require a registry")
		}
		return nil
	}
	// Werks reports registration mistakes with coded panics. This block runs
	// no application callbacks. A failed private binding is simply discarded.
	defer func() {
		if v := recover(); v != nil {
			cause, ok := v.(error)
			if !ok || fwerr.CodeOf(cause) == "" {
				panic(v)
			}
			err = fmt.Errorf("wire: activate RPC binding: %w", cause)
		}
	}()
	b := rpc.NewBinding(s.cfg.contract)
	for name, p := range s.cfg.procedures {
		if p.public && s.cfg.operations[p.op] != nil {
			return errors.New("wire: public procedure conflicts with protected operation")
		}
		p.form = p.install(b)
		p.install = nil
		if !p.public {
			b.Protect(name)
		}
		s.cfg.procedures[name] = p
	}
	if s.cfg.metrics != nil {
		rpc.WithMiddleware(b, measuredDispatch(s.cfg.metrics))
	}
	rpc.WithMiddleware(b, s.dispatch)
	b.Activate()
	s.cfg.binding = b
	return nil
}

// earlyRPC checks streams and uploads before handing the request to Werks.
// This keeps the admitted context and concurrency slot alive across parsing,
// middleware and delivery. Werks also accepts a slash before a procedure
// name. Reject that alias instead of letting it bypass the exact route.
func (s *Server) earlyRPC(next http.Handler) http.Handler {
	const prefix = "/_fw/rpc/"
	routes := make(map[string]http.Handler)
	for name, p := range s.cfg.procedures {
		if !p.early {
			continue
		}
		handler, err := s.Protect(p.op, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			user, err := s.principal(r.Context())
			if err != nil {
				s.writeError(w, r, err)
				return
			}
			ctx, cancel := context.WithDeadline(r.Context(), user.ExpiresAt)
			defer cancel()
			next.ServeHTTP(w, r.WithContext(ctx))
		}))
		if err != nil {
			return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Cache-Control", "no-store")
				http.Error(w, http.StatusText(http.StatusServiceUnavailable), http.StatusServiceUnavailable)
			})
		}
		routes[prefix+name] = handler
	}
	if len(routes) == 0 {
		return next
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if route := routes[r.URL.Path]; route != nil {
			route.ServeHTTP(w, r)
			return
		}
		// A raw binding.HTTPHandler also accepts /name. Reserve only
		// the canonical RPC path and refuse this ambiguous alias.
		if strings.HasPrefix(r.URL.Path, prefix+"/") || routes[prefix+strings.TrimPrefix(r.URL.Path, "/")] != nil {
			http.NotFound(w, r)
			return
		}
		next.ServeHTTP(w, r)
	})
}

type admissionKey struct{}
type routeAdmission struct {
	op   identity.Operation
	auth *authentication
	used atomic.Bool
}

func (s *Server) dispatch(next rpc.HandlerFunc) rpc.HandlerFunc {
	return func(ctx context.Context, call *rpc.Call, in any) (any, error) {
		p, ok := s.cfg.procedures[call.Name]
		if !ok {
			return nil, s.statusError(ctx, identity.Unavailable().Err())
		}
		if call.Kind == rpc.KindAction && readOnly(ctx) {
			return nil, s.statusError(ctx, identity.Deny("").Err())
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		ctx, req := s.track(ctx)
		if req == nil {
			return nil, s.statusError(ctx, identity.Unavailable().Err())
		}
		defer s.release(req)
		if tc, ok := rpc.TraceFromContext(ctx); ok {
			// Each batch entry and nested invocation has its own span.
			tc.TraceState = ""
			ctx = rpc.WithTraceContext(ctx, tc.ChildSpan())
		}
		if p.public {
			ctx = s.bind(ctx, identity.Principal{}, identity.Unauthenticated().Err(), false)
			admitted, release, err := s.acquire(ctx, p.op)
			if err != nil {
				return nil, s.statusError(ctx, err)
			}
			defer release()
			return next(admitted, call, in)
		}
		auth, _ := ctx.Value(authenticationKey{}).(*authentication)
		route, _ := ctx.Value(admissionKey{}).(*routeAdmission)
		if route != nil && route.auth == auth && route.op == p.op && auth != nil && auth.server == s && route.used.CompareAndSwap(false, true) {
			if _, err := s.principal(ctx); err != nil {
				return nil, s.statusError(ctx, err)
			}
			return next(ctx, call, in)
		}
		if p.early {
			// A custom mount must never dispatch a stream or upload without
			// its original HTTP request's admission.
			return nil, s.statusError(ctx, identity.Unavailable().Err())
		}
		admitted, release, err := s.admit(ctx, p.op)
		if err != nil {
			return nil, s.statusError(ctx, err)
		}
		defer release()
		return next(admitted, call, in)
	}
}
