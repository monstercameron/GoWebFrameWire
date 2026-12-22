//go:build !js || !wasm

// Package access provides HTTP response tracking, completion records and
// panic recovery.
package access

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"runtime/debug"
	"time"

	"github.com/monstercameron/GoWebFrameWerks/app"
	"github.com/monstercameron/GoWebFrameWerks/rpc"
)

const (
	requestIDHeader = app.HeaderFWRequestID

	// MaxStackBytes bounds the stack attached to panic records and panic pages.
	MaxStackBytes = 64 << 10
	// maxContentEncodingBytes bounds the Content-Encoding value copied to logs.
	maxContentEncodingBytes = 64
)

type peerKey struct{}

type peerLog struct {
	source, origin, client string
}

// PanicFunc renders a response for a panic that occurred before commitment.
// It receives the recovered value and a bounded stack. The value must not be
// logged or sent to the client by default.
type PanicFunc func(w http.ResponseWriter, r *http.Request, value any, stack []byte)

// Options shapes the records written by WrapWith. The zero value behaves like
// Wrap with a nil logger.
type Options struct {
	// Logger receives completion and panic records. A nil Logger disables both
	// and skips Skip and Fields.
	Logger *slog.Logger
	// Level is the completion record level. Its zero value is slog.LevelInfo.
	Level slog.Level
	// Skip suppresses the completion record when it returns true. A panic in
	// Skip is treated as false.
	Skip func(r *http.Request, status int) bool
	// Fields adds attributes to the completion record. A panic in Fields drops
	// those attributes but keeps the record.
	Fields func(r *http.Request) []slog.Attr
	// Panic renders the response for a panic before commitment. A nil Panic
	// writes a plain 500.
	Panic PanicFunc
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
	return WrapWith(next, Options{Logger: logger})
}

// WrapWith behaves like Wrap and shapes its records with opts.
func WrapWith(next http.Handler, opts Options) http.Handler {
	logger := opts.Logger
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Capture request basics before next runs, since handlers may mutate r.
		method, path, proto := r.Method, r.URL.Path, r.Proto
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
			if p == http.ErrAbortHandler {
				abort = true
			} else if p != nil {
				stack := PanicStack()
				logPanic(logger, ctx, "http handler panic", id, method, path, p, stack)
				abort = tw.committed || servePanic(tw, r, p, stack, opts.Panic, logger, ctx, id)
				if abort {
					p = http.ErrAbortHandler
				}
			}
			if !tw.committed {
				tw.applyHeaders()
			}
			if logger != nil && !skip(opts.Skip, r, tw.statusCode()) {
				attrs := []slog.Attr{
					slog.String("request_id", id),
					slog.String("method", method),
					slog.String("path", path),
					slog.String("proto", proto),
					slog.Int("status", tw.statusCode()),
					slog.Int64("duration_ms", time.Since(start).Milliseconds()),
					slog.Int64("bytes", tw.bytes),
				}
				if ce := tw.Header().Get("Content-Encoding"); ce != "" && len(ce) <= maxContentEncodingBytes {
					attrs = append(attrs, slog.String("content_encoding", ce))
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
				attrs = append(attrs, fields(opts.Fields, r)...)
				logger.LogAttrs(ctx, opts.Level, "http request complete", attrs...)
			}
			if abort {
				panic(p)
			}
		}()
		next.ServeHTTP(tw, r)
	})
}

// PanicStack returns debug.Stack bounded to MaxStackBytes.
func PanicStack() []byte {
	s := debug.Stack()
	if len(s) > MaxStackBytes {
		s = s[:MaxStackBytes]
	}
	return s
}

// servePanic renders the panic page, or a plain 500 when the page writes
// nothing or panics before commitment. It reports true when the page panicked
// after committing, so the caller must abort the connection.
func servePanic(tw *trackingWriter, r *http.Request, value any, stack []byte, page PanicFunc, logger *slog.Logger, ctx context.Context, id string) bool {
	// Drop handler headers so neither the page nor the fallback inherits them.
	clear(tw.Header())
	tw.Header().Set(requestIDHeader, id)
	if page != nil {
		pageValue, pageStack := runPage(tw, r, page, value, stack)
		if pageValue != nil {
			logPanic(logger, ctx, "http panic handler panic", id, r.Method, r.URL.Path, pageValue, pageStack)
			if tw.committed {
				return true
			}
		} else if tw.committed {
			return false
		}
		// A page that wrote nothing gets the plain fallback below.
		clear(tw.Header())
		tw.Header().Set(requestIDHeader, id)
	}
	http.Error(tw, http.StatusText(http.StatusInternalServerError), http.StatusInternalServerError)
	return false
}

// runPage calls page with an implicit 500 status. It returns the value
// recovered from page, or nil when page returned normally.
func runPage(tw *trackingWriter, r *http.Request, page PanicFunc, value any, stack []byte) (recovered any, recoveredStack []byte) {
	defer func() {
		if p := recover(); p != nil {
			recovered = p
			recoveredStack = PanicStack()
		}
	}()
	tw.fallbackCode = http.StatusInternalServerError
	page(tw, r, value, stack)
	return nil, nil
}

// logPanic writes a panic record without the panic value. http.ErrAbortHandler
// is never logged as a panic.
func logPanic(logger *slog.Logger, ctx context.Context, msg, id, method, path string, value any, stack []byte) {
	if logger == nil || value == http.ErrAbortHandler {
		return
	}
	logger.LogAttrs(ctx, slog.LevelError, msg,
		slog.String("request_id", id),
		slog.String("method", method),
		slog.String("path", path),
		slog.String("panic_type", fmt.Sprintf("%T", value)),
		slog.String("stack", string(stack)),
	)
}

// skip runs a caller hook and treats a panic as "do not skip".
func skip(fn func(*http.Request, int) bool, r *http.Request, status int) (skipped bool) {
	if fn == nil {
		return false
	}
	defer func() {
		if recover() != nil {
			skipped = false
		}
	}()
	return fn(r, status)
}

// fields runs a caller hook and drops its attributes when it panics.
func fields(fn func(*http.Request) []slog.Attr, r *http.Request) (attrs []slog.Attr) {
	if fn == nil {
		return nil
	}
	defer func() {
		if recover() != nil {
			attrs = nil
		}
	}()
	return fn(r)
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
	// bytes counts body bytes the underlying writer accepted.
	bytes int64
	// fallbackCode is the status for implicit commitment. Zero means 200.
	fallbackCode int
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

func (w *trackingWriter) defaultCode() int {
	if w.fallbackCode != 0 {
		return w.fallbackCode
	}
	return http.StatusOK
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
		w.WriteHeader(w.defaultCode())
	}
	n, err := w.ResponseWriter.Write(p)
	w.bytes += int64(n)
	return n, err
}

// Unwrap exposes the original writer to http.ResponseController.
func (w *trackingWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func (w *trackingWriter) Flush() {
	if f, ok := w.ResponseWriter.(http.Flusher); ok {
		w.markCommitted(w.defaultCode())
		f.Flush()
	}
}

// FlushError supports ResponseController while recording successful commits.
func (w *trackingWriter) FlushError() error {
	if f, ok := w.ResponseWriter.(interface{ FlushError() error }); ok {
		w.markCommitted(w.defaultCode())
		err := f.FlushError()
		return err
	}
	if f, ok := w.ResponseWriter.(http.Flusher); ok {
		w.markCommitted(w.defaultCode())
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

// ReadFrom keeps the underlying ReaderFrom path, such as sendfile, and counts
// the bytes it reports. The fallback copies through Write, which counts them.
func (w *trackingWriter) ReadFrom(r io.Reader) (int64, error) {
	if !w.committed {
		w.WriteHeader(w.defaultCode())
	}
	if rf, ok := w.ResponseWriter.(io.ReaderFrom); ok {
		n, err := rf.ReadFrom(r)
		w.bytes += n
		return n, err
	}
	return io.Copy(writerOnly{w}, r)
}

type writerOnly struct{ io.Writer }

var _ http.Flusher = (*trackingWriter)(nil)
var _ http.Hijacker = (*trackingWriter)(nil)
var _ http.Pusher = (*trackingWriter)(nil)
var _ io.ReaderFrom = (*trackingWriter)(nil)
