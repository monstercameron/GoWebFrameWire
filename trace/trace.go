//go:build !js || !wasm

// Package trace connects HTTP headers to Werks' request-scoped trace context.
// It does not retain spans or export telemetry.
package trace

import (
	"context"
	"errors"
	"net/http"
	"strings"

	"github.com/monstercameron/GoWebFrameWerks/rpc"
)

// Wrap starts one HTTP span. Place it outside Server.Wrap to correlate
// completion logs and RPC calls. The caller chooses sampling locally, even
// when the inbound trace requests a different sampling decision.
func Wrap(next http.Handler, sampled bool) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx, tc := Start(r.Context(), r.Header, sampled)
		req := r.WithContext(ctx)
		req.Header = r.Header.Clone()
		if req.Header == nil {
			req.Header = make(http.Header)
		}
		replace(req.Header, tc)
		next.ServeHTTP(w, req)
	})
}

// Start derives one local span from a single request or logical OPEN.
// It ignores connection-wide parent spans, baggage and caller sampling.
func Start(ctx context.Context, h http.Header, sampled bool) (context.Context, rpc.TraceContext) {
	parent, ok := extract(h)
	var tc rpc.TraceContext
	if ok {
		tc = parent.ChildSpan()
	} else {
		tc = rpc.NewTraceContext()
	}
	tc.Sampled = sampled
	return rpc.WithTraceContext(ctx, tc), tc
}

// Only an unambiguous version-00 parent can cross the boundary. Check
// length before asking Werks to split the value.
func extract(header http.Header) (rpc.TraceContext, bool) {
	var value string
	for name, values := range header {
		if !strings.EqualFold(name, rpc.TraceparentHeader) {
			continue
		}
		if value != "" || len(values) != 1 || len(values[0]) != 55 || !strings.HasPrefix(values[0], "00-") {
			return rpc.TraceContext{}, false
		}
		value = values[0]
	}
	return rpc.ParseTraceparent(value)
}

// InjectHTTP creates an independent outbound span. Pass the returned context
// to the outgoing request. The caller must own header. Existing trace fields
// and baggage are removed. Without a parent the new trace is unsampled.
func InjectHTTP(ctx context.Context, header http.Header) (context.Context, error) {
	if header == nil {
		return ctx, errors.New("trace: nil header")
	}
	parent, ok := rpc.TraceFromContext(ctx)
	if !ok {
		parent = rpc.TraceContext{}
	}
	child := parent.ChildSpan()
	if !ok {
		child.Sampled = false
	}
	child.TraceState = ""
	replace(header, child)
	return rpc.WithTraceContext(ctx, child), nil
}

func replace(h http.Header, tc rpc.TraceContext) {
	for name := range h {
		if strings.EqualFold(name, rpc.TraceparentHeader) || strings.EqualFold(name, rpc.TracestateHeader) || strings.EqualFold(name, "baggage") {
			delete(h, name)
		}
	}
	h.Set(rpc.TraceparentHeader, rpc.FormatTraceparent(tc))
}
