//go:build !js || !wasm

// Package access provides HTTP response tracking and panic recovery.
package access

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/hex"
	"io"
	"log/slog"
	"net"
	"net/http"
	"time"

	"github.com/monstercameron/GoWebFrameWerks/app"
	"github.com/monstercameron/GoWebFrameWerks/rpc"
)

const requestIDHeader = app.HeaderFWRequestID

type peerKey struct{}

type peerLog struct {
	source, origin, client string
}

// Resolved associates validated peer details with one completion record.
// An outer boundary passes them in context. An integrated boundary can also
// attach them to the active writer before rejecting a request.
func Resolved(ctx context.Context, w http.ResponseWriter, source, origin, client string) context.Context {
	info := peerLog{source: source, origin: origin, client: client}
	if tw, ok := w.(*trackingWriter); ok {
		tw.peer = info
		return ctx
	}
	return context.WithValue(ctx, peerKey{}, info)
}

// Wrap tracks the final HTTP status, logs a safe completion record when logger
// is non-nil, and recovers panics that occur before a response is committed.
// Wrap generates an opaque request ID for the response and completion log.
// The response writer is never buffered.
func Wrap(next http.Handler, logger *slog.Logger) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id := app.RequestIDFromContext(r.Context())
		if !SafeRequestID(id) {
			id = newRequestID()
		}
		ctx := rpc.WithRequestID(app.WithRequestID(r.Context(), id), id)
		r = r.WithContext(ctx)
		r.Header = r.Header.Clone()
		if r.Header == nil {
			r.Header = make(http.Header)
		}
		r.Header.Set(requestIDHeader, id)
		w.Header().Set(requestIDHeader, id)

		peer, _ := ctx.Value(peerKey{}).(peerLog)
		tw := &trackingWriter{ResponseWriter: w, requestID: id, peer: peer}
		start := time.Now()
		defer func() {
			p := recover()
			abort := false
			if p != nil {
				if p == http.ErrAbortHandler {
					abort = true
				} else if tw.committed {
					abort = true
					p = http.ErrAbortHandler
				} else {
					clear(w.Header())
					w.Header().Set(requestIDHeader, id)
					http.Error(tw, http.StatusText(http.StatusInternalServerError), http.StatusInternalServerError)
					if logger != nil {
						logger.Error("http handler panic", "request_id", id)
					}
				}
			}
			if !tw.committed {
				tw.applyHeaders()
			}
			if logger != nil {
				attrs := []slog.Attr{
					slog.String("request_id", id),
					slog.Int("status", tw.statusCode()),
					slog.Int64("duration_ms", time.Since(start).Milliseconds()),
				}
				if tc, ok := rpc.TraceFromContext(ctx); ok {
					attrs = append(attrs, slog.String("trace_id", tc.TraceID), slog.String("span_id", tc.SpanID))
				}
				if tw.peer.source != "" {
					attrs = append(attrs, slog.String("peer_source", tw.peer.source), slog.String("external_origin", tw.peer.origin))
				}
				if tw.peer.client != "" {
					attrs = append(attrs, slog.String("client_ip", tw.peer.client))
				}
				logger.LogAttrs(ctx, slog.LevelInfo, "http request complete", attrs...)
			}
			if abort {
				panic(p)
			}
		}()
		next.ServeHTTP(tw, r)
	})
}

// SafeRequestID reports whether id is bounded and safe for structured records.
func SafeRequestID(id string) bool {
	if id == "" || len(id) > 128 {
		return false
	}
	for _, c := range id {
		if !((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') ||
			(c >= '0' && c <= '9') || c == '-' || c == '_' || c == '.') {
			return false
		}
	}
	return true
}

func newRequestID() string {
	var b [16]byte
	rand.Read(b[:]) // Go 1.28 always fills b or terminates the process.
	return "req-" + hex.EncodeToString(b[:])
}

type trackingWriter struct {
	http.ResponseWriter
	requestID string
	code      int
	committed bool
	private   bool
	peer      peerLog
}

// Private prevents a later handler from making an authenticated response public.
func Private(w http.ResponseWriter) {
	if tw, ok := w.(*trackingWriter); ok {
		tw.private = true
	}
	w.Header().Set("Cache-Control", "private, no-store")
}

func (w *trackingWriter) applyHeaders() {
	w.Header().Set(requestIDHeader, w.requestID)
	if w.private {
		w.Header().Set("Cache-Control", "private, no-store")
	}
}

func (w *trackingWriter) Header() http.Header { return w.ResponseWriter.Header() }

func (w *trackingWriter) WriteHeader(code int) {
	if w.committed {
		return
	}
	if code >= 100 && code < 200 && code != http.StatusSwitchingProtocols {
		w.ResponseWriter.WriteHeader(code)
		return
	}
	w.markCommitted(code)
	w.ResponseWriter.WriteHeader(code)
}

func (w *trackingWriter) Write(p []byte) (int, error) {
	if !w.committed {
		w.WriteHeader(http.StatusOK)
	}
	return w.ResponseWriter.Write(p)
}

// Unwrap exposes the original writer to http.ResponseController.
func (w *trackingWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func (w *trackingWriter) Flush() {
	if f, ok := w.ResponseWriter.(http.Flusher); ok {
		w.markCommitted(http.StatusOK)
		f.Flush()
	}
}

// FlushError supports ResponseController while recording successful commits.
func (w *trackingWriter) FlushError() error {
	if f, ok := w.ResponseWriter.(interface{ FlushError() error }); ok {
		w.markCommitted(http.StatusOK)
		err := f.FlushError()
		return err
	}
	if f, ok := w.ResponseWriter.(http.Flusher); ok {
		w.markCommitted(http.StatusOK)
		f.Flush()
		return nil
	}
	return http.ErrNotSupported
}

func (w *trackingWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	h, ok := w.ResponseWriter.(http.Hijacker)
	if !ok {
		return nil, nil, http.ErrNotSupported
	}
	conn, rw, err := h.Hijack()
	if err == nil {
		w.markCommitted(http.StatusSwitchingProtocols)
	}
	return conn, rw, err
}

// Push forwards HTTP/2 server push when the underlying writer supports it.
func (w *trackingWriter) Push(target string, opts *http.PushOptions) error {
	p, ok := w.ResponseWriter.(http.Pusher)
	if !ok {
		return http.ErrNotSupported
	}
	return p.Push(target, opts)
}

func (w *trackingWriter) statusCode() int {
	if w.code == 0 {
		return http.StatusOK
	}
	return w.code
}

func (w *trackingWriter) markCommitted(code int) {
	if !w.committed {
		w.code = code
		w.committed = true
		w.applyHeaders()
	}
}

func (w *trackingWriter) ReadFrom(r io.Reader) (int64, error) {
	if !w.committed {
		w.WriteHeader(http.StatusOK)
	}
	if rf, ok := w.ResponseWriter.(io.ReaderFrom); ok {
		return rf.ReadFrom(r)
	}
	return io.Copy(writerOnly{w.ResponseWriter}, r)
}

type writerOnly struct{ io.Writer }

var _ http.Flusher = (*trackingWriter)(nil)
var _ http.Hijacker = (*trackingWriter)(nil)
var _ http.Pusher = (*trackingWriter)(nil)
var _ io.ReaderFrom = (*trackingWriter)(nil)
