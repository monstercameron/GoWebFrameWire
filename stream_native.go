//go:build !js || !wasm

package wire

import (
	"context"
	"errors"
	"net/http"
	"sync/atomic"

	"github.com/monstercameron/GoWebFrameWerks/rpc"
)

// WithStream registers a protected typed Werks server-sent event stream.
// Its name is the operation name used by WithOperation and WithLimits.
func WithStream[In, Out any](proc *rpc.StreamDef[In, Out], handler func(context.Context, In, *rpc.StreamWriter[Out]) error, check Admission) Option {
	return func(c *config) error {
		if proc == nil || handler == nil || check == nil {
			return errors.New("wire: missing RPC stream or admission")
		}
		var name string
		if *proc != (rpc.StreamDef[In, Out]{}) {
			name = proc.Name()
		}
		if c.activeSSE == nil {
			c.activeSSE = new(atomic.Int64)
		}
		active := c.activeSSE
		if err := c.register(name, check, false, true, func(b *rpc.Binding) http.Handler {
			rpc.HandleStream(b, proc, func(ctx context.Context, in In, w *rpc.StreamWriter[Out]) error {
				active.Add(1)
				defer active.Add(-1)
				return handler(ctx, in, w)
			})
			return nil
		}); err != nil {
			return err
		}
		p := c.procedures[name]
		p.stream = true
		c.procedures[name] = p
		return nil
	}
}
