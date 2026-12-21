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
	"sync"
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
	// RenderTimeout bounds queue wait and all SSR loader and render work.
	RenderTimeout time.Duration
	// Shell is a static, data-free fallback for eligible GET requests.
	Shell []byte
}

// Admission implements app.SSRAdmission with per-route concurrency and a
// bounded wait queue. It is safe for concurrent use.
type Admission struct {
	routes   map[string]*routeState
	hasShell bool
	pressure admissionPressure
}

type admissionPressure struct {
	waiting          atomic.Int64
	admitted         atomic.Uint64
	rejected         atomic.Uint64
	fallbacks        atomic.Uint64
	totalWait        atomic.Int64
	loaderSamples    atomic.Uint64
	totalLoader      atomic.Int64
	firstByteSamples atomic.Uint64
	totalFirstByte   atomic.Int64
}

type routeState struct {
	limit         *rpc.ConcurrencyLimiter
	renderTimeout time.Duration
	shell         []byte
}

// New validates and constructs route-scoped SSR admission. MaxInFlight must
// be positive, MaxQueue must be non-negative, and QueueTimeout must be
// positive when MaxQueue is nonzero. RenderTimeout, when positive, bounds the
// queue wait and complete render. Shell bytes are copied at construction.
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
		if cfg.QueueTimeout < 0 || cfg.RenderTimeout < 0 {
			return nil, fmt.Errorf("render route %q has a negative timeout", cfg.Pattern)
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
			renderTimeout: cfg.RenderTimeout,
			shell:         bytes.Clone(cfg.Shell),
		}
		a.hasShell = a.hasShell || len(cfg.Shell) != 0
	}
	return a, nil
}

// AcquireContext bounds the complete render, including admission queue time
// and loader work, when Route.RenderTimeout is positive. The returned release
// function releases admission and cancels the derived context exactly once.
func (a *Admission) AcquireContext(ctx context.Context, pattern string) (context.Context, func(), error) {
	if a == nil || ctx == nil || a.routes[pattern] == nil {
		return nil, nil, errors.New("render: missing admission policy or context")
	}
	state := a.routes[pattern]
	renderCtx := ctx
	cancel := func() {}
	if state.renderTimeout > 0 {
		renderCtx, cancel = context.WithTimeout(ctx, state.renderTimeout)
	}
	release, err := a.Acquire(renderCtx, pattern)
	if err != nil {
		cancel()
		return nil, nil, err
	}
	var once sync.Once
	return renderCtx, func() {
		once.Do(func() {
			release()
			cancel()
		})
	}, nil
}

type fallbackKey struct{ owner *Admission }

// Acquire applies the configured Werks limiter after route guards. Missing
// policies fail closed. Werks calls release when rendering ends.
func (a *Admission) Acquire(ctx context.Context, pattern string) (func(), error) {
	if a == nil || ctx == nil || a.routes[pattern] == nil {
		return nil, errors.New("render: missing admission policy or context")
	}
	state := a.routes[pattern]
	started := time.Now()
	a.pressure.waiting.Add(1)
	release, err := state.limit.Acquire(ctx)
	a.pressure.waiting.Add(-1)
	a.pressure.totalWait.Add(int64(time.Since(started)))
	if err == nil {
		a.pressure.admitted.Add(1)
		return release, nil
	}
	var status *rpc.StatusError
	if ctx.Err() != nil || !errors.As(err, &status) || status.Status != http.StatusServiceUnavailable {
		return nil, err
	}
	a.pressure.rejected.Add(1)
	if len(state.shell) != 0 {
		if signal, ok := ctx.Value(fallbackKey{a}).(*atomic.Pointer[routeState]); ok {
			signal.Store(state)
		}
	}
	return nil, err
}

// ObserveSSRLoader records one route loader phase. Werks invokes this after
// resolved route loaders finish in both buffered and streamed SSR modes.
func (a *Admission) ObserveSSRLoader(_ string, duration time.Duration) {
	if a == nil || duration < 0 {
		return
	}
	a.pressure.loaderSamples.Add(1)
	a.pressure.totalLoader.Add(int64(duration))
}

// Pressure returns an aggregate snapshot of current render admission and
// cumulative outcomes. Waiting counts outstanding limiter acquisitions,
// including brief uncontended calls. TotalWait includes acquisition overhead.
// FirstByteSamples counts final headers, implicit writes and successful flushes
// through Wrap, once per GET.
func (a *Admission) Pressure() Pressure {
	if a == nil {
		return Pressure{}
	}
	pressure := Pressure{
		Waiting:          int(a.pressure.waiting.Load()),
		Admitted:         a.pressure.admitted.Load(),
		Rejected:         a.pressure.rejected.Load(),
		Fallbacks:        a.pressure.fallbacks.Load(),
		TotalWait:        time.Duration(a.pressure.totalWait.Load()),
		LoaderSamples:    a.pressure.loaderSamples.Load(),
		TotalLoader:      time.Duration(a.pressure.totalLoader.Load()),
		FirstByteSamples: a.pressure.firstByteSamples.Load(),
		TotalFirstByte:   time.Duration(a.pressure.totalFirstByte.Load()),
	}
	for _, state := range a.routes {
		pressure.Active += state.limit.InFlight()
	}
	return pressure
}

// Wrap measures time to first response and enables optional shell fallback
// on the Werks SSR handler configured
// with app.WithSSRAdmission(a). Only the resolved route's own overload can
// select a shell. Place compression outside Wrap. Mount it on page handlers only.
func (a *Admission) Wrap(next http.Handler) http.Handler {
	if a == nil || next == nil {
		return next
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			next.ServeHTTP(w, r)
			return
		}
		fw := &fallbackWriter{ResponseWriter: w, ctx: r.Context(), admission: a, started: time.Now()}
		if a.hasShell {
			r = r.WithContext(context.WithValue(r.Context(), fallbackKey{a}, &fw.overload))
		}
		next.ServeHTTP(fw, r)
	})
}

type fallbackWriter struct {
	http.ResponseWriter
	ctx                 context.Context
	admission           *Admission
	started             time.Time
	overload            atomic.Pointer[routeState]
	committed, replaced bool
}

func (w *fallbackWriter) recordFirstByte() {
	if w.admission == nil || w.started.IsZero() {
		return
	}
	w.admission.pressure.firstByteSamples.Add(1)
	w.admission.pressure.totalFirstByte.Add(int64(time.Since(w.started)))
	w.started = time.Time{}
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
		w.recordFirstByte()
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
	w.recordFirstByte()
	n, err := w.ResponseWriter.Write(state.shell)
	if err != nil || n != len(state.shell) {
		panic(http.ErrAbortHandler)
	}
	w.admission.pressure.fallbacks.Add(1)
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
	err := http.NewResponseController(w.ResponseWriter).Flush()
	if err == nil {
		w.recordFirstByte()
	}
	return err
}

func (w *fallbackWriter) Flush() {
	_ = w.FlushError() // http.Flusher has no error return.
}

var _ app.SSRAdmission = (*Admission)(nil)
