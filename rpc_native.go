//go:build !js || !wasm

package wire

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"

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
	contract   *rpc.Registry
	procedures map[string]procedure
	binding    *rpc.Binding
}

type procedure struct {
	install func(*rpc.Binding)
	op      identity.Operation
	public  bool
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
		// Accept only concrete Werks declarations. An embedded marker must not
		// be able to substitute a different procedure name for the same binding.
		var name string
		switch p := proc.(type) {
		case *rpc.QueryDef[In, Out]:
			if p != nil && *p != (rpc.QueryDef[In, Out]{}) {
				name = p.Name()
			}
		case *rpc.ActionDef[In, Out]:
			if p != nil && *p != (rpc.ActionDef[In, Out]{}) {
				name = p.Name()
			}
		}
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
		c.procedures[name] = procedure{op: op, public: public, install: func(b *rpc.Binding) {
			rpc.Handle(b, proc, handler)
			if !public {
				b.Protect(name)
			}
		}}
		return nil
	}
}

// Binding returns the activated Werks binding, or nil without WithRegistry.
// Pass the binding to rpc.Invoke. Treat its dispatch registry as read-only.
func (s *Server) Binding() *rpc.Binding { return s.cfg.binding }

func (s *Server) activate() (err error) {
	if s.cfg.contract == nil {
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
	for _, p := range s.cfg.procedures {
		if p.public && s.cfg.operations[p.op] != nil {
			return errors.New("wire: public procedure conflicts with protected operation")
		}
		p.install(b)
	}
	rpc.WithMiddleware(b, s.dispatch)
	b.Activate()
	s.cfg.binding = b
	return nil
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
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		ctx, req := s.track(ctx)
		if req == nil {
			return nil, s.statusError(ctx, identity.Unavailable().Err())
		}
		defer s.release(req)
		if p.public {
			ctx = s.bind(ctx, identity.Principal{}, identity.Unauthenticated().Err(), false)
			return next(ctx, call, in)
		}
		auth, _ := ctx.Value(authenticationKey{}).(*authentication)
		route, _ := ctx.Value(admissionKey{}).(*routeAdmission)
		if route != nil && route.auth == auth && route.op == p.op && auth != nil && auth.server == s && route.used.CompareAndSwap(false, true) {
			if _, err := s.principal(ctx); err != nil {
				return nil, s.statusError(ctx, err)
			}
			return next(ctx, call, in)
		}
		admitted, release, err := s.admit(ctx, p.op)
		if err != nil {
			return nil, s.statusError(ctx, err)
		}
		defer release()
		return next(admitted, call, in)
	}
}
