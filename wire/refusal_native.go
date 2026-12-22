//go:build !js || !wasm

package wire

import (
	"fmt"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/monstercameron/GoWebFrameWire/internal/access"
)

// refusal answers requests that admission does not take, while the server is
// draining or stopped. The zero value writes the plain 503 with Retry-After 1.
type refusal struct {
	retryAfter string
	page       http.Handler
	logger     *slog.Logger
}

// zeroRefusal serves a Server that was not built with New.
var zeroRefusal = refusal{retryAfter: "1"}

// newRefusal builds the refusal for a validated configuration. A zero retry
// falls back to the drain delay.
func newRefusal(retry, drainDelay time.Duration, page http.Handler, logger *slog.Logger) *refusal {
	if retry == 0 {
		retry = drainDelay
	}
	return &refusal{retryAfter: retryAfterValue(retry), page: page, logger: logger}
}

// retryAfterValue formats d as whole seconds, rounded up, with a minimum of 1.
func retryAfterValue(d time.Duration) string {
	secs := d / time.Second
	if d%time.Second != 0 {
		secs++
	}
	if secs < 1 {
		secs = 1
	}
	return strconv.FormatInt(int64(secs), 10)
}

// serve writes the refusal. It is never admitted, tracked or access logged.
func (f *refusal) serve(w http.ResponseWriter, r *http.Request) {
	f.setHeaders(w, r)
	if f.page == nil {
		http.Error(w, http.StatusText(http.StatusServiceUnavailable), http.StatusServiceUnavailable)
		return
	}
	rw := &refusalWriter{ResponseWriter: w}
	if f.runPage(rw, r) {
		if rw.committed {
			// Abort silently: the page's panic value must not reach the client.
			panic(http.ErrAbortHandler)
		}
		clear(w.Header())
		f.setHeaders(w, r)
		http.Error(w, http.StatusText(http.StatusServiceUnavailable), http.StatusServiceUnavailable)
		return
	}
	rw.commit()
}

func (f *refusal) setHeaders(w http.ResponseWriter, r *http.Request) {
	h := w.Header()
	h.Set("Retry-After", f.retryAfter)
	h.Set("Cache-Control", "no-store")
	if r.ProtoMajor == 1 {
		// Connection is hop-by-hop: HTTP/2 and HTTP/3 forbid it.
		h.Set("Connection", "close")
	}
}

// runPage calls the custom page and reports whether it panicked. The panic
// value is never sent to the client. Its type and stack are logged.
func (f *refusal) runPage(rw *refusalWriter, r *http.Request) (panicked bool) {
	defer func() {
		p := recover()
		if p == nil {
			return
		}
		panicked = true
		if f.logger != nil && p != http.ErrAbortHandler {
			f.logger.LogAttrs(r.Context(), slog.LevelError, "http unavailable handler panic",
				slog.String("method", r.Method),
				slog.String("path", r.URL.Path),
				slog.String("panic_type", fmt.Sprintf("%T", p)),
				slog.String("stack", string(access.PanicStack())),
			)
		}
	}()
	f.page.ServeHTTP(rw, r)
	return false
}

// refusalWriter commits 503 for every refusal status, so a custom page cannot
// turn a refusal into a success. Informational 1xx responses pass through.
type refusalWriter struct {
	http.ResponseWriter
	committed bool
}

func (w *refusalWriter) commit() {
	if w.committed {
		return
	}
	w.committed = true
	w.ResponseWriter.WriteHeader(http.StatusServiceUnavailable)
}

func (w *refusalWriter) WriteHeader(code int) {
	if w.committed {
		return
	}
	if code >= 100 && code < 200 && code != http.StatusSwitchingProtocols {
		w.ResponseWriter.WriteHeader(code)
		return
	}
	w.commit()
}

func (w *refusalWriter) Write(p []byte) (int, error) {
	w.commit()
	return w.ResponseWriter.Write(p)
}

// Unwrap exposes the original writer to http.ResponseController.
func (w *refusalWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

// Flush commits the refusal status before flushing.
func (w *refusalWriter) Flush() {
	w.commit()
	if f, ok := w.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

// FlushError lets http.ResponseController flush after committing the refusal.
func (w *refusalWriter) FlushError() error {
	w.commit()
	if f, ok := w.ResponseWriter.(interface{ FlushError() error }); ok {
		return f.FlushError()
	}
	if f, ok := w.ResponseWriter.(http.Flusher); ok {
		f.Flush()
		return nil
	}
	return http.ErrNotSupported
}
