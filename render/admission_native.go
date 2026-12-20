//go:build !js || !wasm

// Package render connects server-rendered Werks pages to admission limits and private cache scopes.
package render

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/monstercameron/GoWebFrameWerks/app"
	"github.com/monstercameron/GoWebFrameWerks/rpc"
)

// Route configures independent bounded admission for one Werks route pattern.
// Shell is an optional static, data-free document used only after Werks has
// resolved the route and its guards and admission then rejected the request.
// A route with Shell is intended for buffered, shell-safe GET pages.
type Route struct {
	Pattern      string
	MaxInFlight  int
	MaxQueue     int
	QueueTimeout time.Duration
	Shell        []byte
}

// Admission implements app.SSRAdmission with per-route concurrency and a
// bounded wait queue. It is safe for concurrent use.
type Admission struct {
	routes   map[string]*routeState
	hasShell bool
}

type routeState struct {
	limit *rpc.ConcurrencyLimiter
	shell []byte
}

// New validates and constructs route-scoped SSR admission. MaxInFlight must
// be positive, MaxQueue must be non-negative, and QueueTimeout must be
// positive when MaxQueue is nonzero. Shell bytes are copied at construction.
func New(routes ...Route) (*Admission, error) {
	if len(routes) == 0 {
		return nil, errors.New("render admission requires at least one route")
	}
	a := &Admission{routes: make(map[string]*routeState, len(routes))}
	for _, cfg := range routes {
		if cfg.Pattern == "" || strings.TrimSpace(cfg.Pattern) != cfg.Pattern {
			return nil, errors.New("invalid render route pattern")
		}
		if cfg.MaxInFlight <= 0 || cfg.MaxQueue < 0 {
			return nil, fmt.Errorf("render route %q has invalid concurrency limits", cfg.Pattern)
		}
		if cfg.QueueTimeout < 0 {
			return nil, fmt.Errorf("render route %q has a negative queue timeout", cfg.Pattern)
		}
		if cfg.MaxQueue > 0 && cfg.QueueTimeout <= 0 {
			return nil, fmt.Errorf("render route %q requires a positive queue timeout", cfg.Pattern)
		}
		if _, exists := a.routes[cfg.Pattern]; exists {
			return nil, fmt.Errorf("duplicate render route pattern %q", cfg.Pattern)
		}
		a.routes[cfg.Pattern] = &routeState{
			limit: rpc.NewConcurrencyLimiter(rpc.ConcurrencyConfig{
				MaxInFlight: cfg.MaxInFlight, MaxQueue: cfg.MaxQueue, QueueTimeout: cfg.QueueTimeout,
			}),
			shell: bytes.Clone(cfg.Shell),
		}
		a.hasShell = a.hasShell || len(cfg.Shell) != 0
	}
	return a, nil
}

type fallbackKey struct{ owner *Admission }

// Acquire applies the configured Werks limiter after route guards. Missing
// policies fail closed. Werks calls release when rendering ends.
func (a *Admission) Acquire(ctx context.Context, pattern string) (func(), error) {
	if a == nil || ctx == nil || a.routes[pattern] == nil {
		return nil, errors.New("render: missing admission policy or context")
	}
	state := a.routes[pattern]
	release, err := state.limit.Acquire(ctx)
	if err != nil && len(state.shell) != 0 && ctx.Err() == nil {
		var status *rpc.StatusError
		if errors.As(err, &status) && status.Status == http.StatusServiceUnavailable {
			if signal, ok := ctx.Value(fallbackKey{a}).(*atomic.Pointer[routeState]); ok {
				signal.Store(state)
			}
		}
	}
	return release, err
}

// Wrap enables static shell fallback on the Werks SSR handler configured
// with app.WithSSRAdmission(a). Only the resolved route's own overload can
// select a shell. Place compression outside Wrap. Mount it on page handlers only.
func (a *Admission) Wrap(next http.Handler) http.Handler {
	if a == nil || !a.hasShell || next == nil {
		return next
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			next.ServeHTTP(w, r)
			return
		}
		fw := &fallbackWriter{ResponseWriter: w, ctx: r.Context()}
		ctx := context.WithValue(r.Context(), fallbackKey{a}, &fw.overload)
		next.ServeHTTP(fw, r.WithContext(ctx))
	})
}

type fallbackWriter struct {
	http.ResponseWriter
	ctx                 context.Context
	overload            atomic.Pointer[routeState]
	committed, replaced bool
}

func (w *fallbackWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func (w *fallbackWriter) WriteHeader(status int) {
	if w.committed {
		return
	}
	if status < 200 && status != http.StatusSwitchingProtocols {
		w.ResponseWriter.WriteHeader(status)
		return
	}
	w.committed = true
	state := w.overload.Load()
	if status != http.StatusServiceUnavailable || state == nil || w.ctx.Err() != nil || w.Header().Get("Content-Encoding") != "" {
		w.ResponseWriter.WriteHeader(status)
		return
	}
	w.replaced = true
	h := w.Header()
	h.Del("Retry-After")
	h.Del("ETag")
	h.Set("Content-Type", "text/html; charset=utf-8")
	h.Set("Content-Length", strconv.Itoa(len(state.shell)))
	h.Set("Cache-Control", "private, no-store")
	w.ResponseWriter.WriteHeader(http.StatusOK)
	if _, err := w.ResponseWriter.Write(state.shell); err != nil {
		panic(http.ErrAbortHandler)
	}
}

func (w *fallbackWriter) Write(p []byte) (int, error) {
	if !w.committed {
		w.WriteHeader(http.StatusOK)
	}
	if w.replaced {
		return len(p), nil
	}
	return w.ResponseWriter.Write(p)
}

func (w *fallbackWriter) FlushError() error {
	w.committed = true
	return http.NewResponseController(w.ResponseWriter).Flush()
}

func (w *fallbackWriter) Flush() {
	_ = w.FlushError() // http.Flusher has no error return.
}

var _ app.SSRAdmission = (*Admission)(nil)
