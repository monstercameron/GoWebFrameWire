//go:build !js || !wasm

package wire

import (
	"context"
	"errors"
	"net/http"

	"github.com/monstercameron/GoWebFrameWerks/rpc"
)

// WithForm registers a protected Werks action and its progressive form.
// Mount FormHandler(proc.Name) at proc.Endpoint inside Wrap.
func WithForm[In, Out any](proc rpc.FormProc[In, Out], decode func(map[string][]string) (In, error), handler func(context.Context, In) (Out, error), check Admission) Option {
	return func(c *config) error {
		if decode == nil || handler == nil || check == nil || proc.Endpoint == "" {
			return errors.New("wire: invalid protected form")
		}
		return c.register(proc.Name, check, false, false, func(b *rpc.Binding) http.Handler {
			return rpc.BindForm(b, proc, decode, handler)
		})
	}
}

// FormHandler returns the protected form endpoint from this server's binding.
// Its admission runs before the first body read. JSON calls use the same action.
func (s *Server) FormHandler(name string) (http.Handler, error) {
	if s == nil || s.cfg.procedures[name].form == nil {
		return nil, errors.New("wire: form is not registered")
	}
	p := s.cfg.procedures[name]
	return s.Protect(p.op, p.form)
}

// WithUpload registers a protected Werks multipart upload. Serve the canonical
// /_fw/rpc/ path inside Wrap so admission precedes multipart parsing.
func WithUpload[Out any](proc *rpc.UploadDef[Out], handler func(context.Context, rpc.UploadedFile) (Out, error), check Admission) Option {
	return func(c *config) error {
		if proc == nil || *proc == (rpc.UploadDef[Out]{}) || handler == nil || check == nil {
			return errors.New("wire: invalid protected upload")
		}
		return c.register(proc.Name(), check, false, true, func(b *rpc.Binding) http.Handler {
			rpc.HandleUpload(b, proc, handler)
			return nil
		})
	}
}
