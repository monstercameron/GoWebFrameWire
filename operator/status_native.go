//go:build !js || !wasm

package operator

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"time"

	"github.com/monstercameron/GoWebFrameWerks/rpc"
	"github.com/monstercameron/GoWebFrameWire/delivery"
	"github.com/monstercameron/GoWebFrameWire/identity"
	"github.com/monstercameron/GoWebFrameWire/render"
	wire "github.com/monstercameron/GoWebFrameWire/wire"
)

// AccessCheck applies the application's operator role and app scope policy.
// The application ID is fixed when the handler is constructed.
type AccessCheck func(context.Context, identity.Principal, string) identity.Outcome

// Config fixes one application's operator policy at startup. Access must check
// the role and application independently of the server's operation admission.
// Revision must consult the authoritative session store on every call.
type Config struct {
	ApplicationID string
	Operation     identity.Operation
	Access        AccessCheck
	Revision      delivery.RevisionFunc
	// Activity optionally adds the current tenant's latest delegated calls.
	Activity *Activity
	// RPC and Render optionally expose totals from this application's own
	// Werks registry and Wire render admission controller.
	RPC    *rpc.MetricsRegistry
	Render *render.Admission
	// Interval sets the live refresh period. Zero selects five seconds.
	Interval time.Duration
	// MaxSubscribers bounds simultaneous live requests. Zero selects 16.
	MaxSubscribers int
}

// Monitor serves one protected application. The caller owns the Wire server.
type Monitor struct {
	server      *wire.Server
	cfg         Config
	subscribers atomic.Int64
	status      http.Handler
	stream      http.Handler
}

// New constructs a read-only monitor. Declare cfg.Operation using
// wire.WithOperation and configure its quotas on server before calling New.
func New(server *wire.Server, cfg Config) (*Monitor, error) {
	if server == nil || !validActivityID(cfg.ApplicationID) || cfg.Operation.Name() == "" || cfg.Access == nil || cfg.Revision == nil {
		return nil, errors.New("operator: missing server, application, operation, access or revision check")
	}
	if cfg.Interval == 0 {
		cfg.Interval = 5 * time.Second
	}
	if cfg.MaxSubscribers == 0 {
		cfg.MaxSubscribers = 16
	}
	if cfg.Interval < time.Second || cfg.Interval > time.Minute || cfg.MaxSubscribers < 1 || cfg.MaxSubscribers > 1024 {
		return nil, errors.New("operator: invalid interval or subscriber bound")
	}
	m := &Monitor{server: server, cfg: cfg}
	stream, err := m.live()
	if err != nil {
		return nil, err
	}
	m.status, err = m.protect(http.MethodGet, http.HandlerFunc(m.read))
	if err != nil {
		return nil, err
	}
	m.stream, err = m.protect(http.MethodPost, stream)
	if err != nil {
		return nil, err
	}
	return m, nil
}

// Handler returns the GET snapshot endpoint with Wire authentication included.
func (m *Monitor) Handler() http.Handler { return m.status }

// StreamHandler returns the Werks SSE endpoint. POST an empty JSON object.
// Mount on a dedicated path outside the public probes and Wire RPC namespace.
func (m *Monitor) StreamHandler() http.Handler { return m.stream }

func (m *Monitor) protect(method string, next http.Handler) (http.Handler, error) {
	protected, err := m.server.Protect(m.cfg.Operation, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p, ok := identity.From(r.Context())
		if !ok {
			writeError(w, http.StatusUnauthorized)
			return
		}
		if p.Delegated || p.Tenant == "" || p.Revision == 0 {
			writeError(w, http.StatusForbidden)
			return
		}
		ctx, cancel := context.WithDeadline(r.Context(), p.ExpiresAt)
		defer cancel()
		if !m.authorized(w, ctx, p) {
			return
		}
		next.ServeHTTP(w, r.WithContext(ctx))
	}))
	if err != nil {
		return nil, err
	}
	wrapped := m.server.Wrap(protected)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "private, no-store")
		// A catch-all mount must never expose the server's reserved routes.
		if strings.HasPrefix(r.URL.Path, "/_fw/") {
			writeError(w, http.StatusNotFound)
			return
		}
		if r.Method != method {
			w.Header().Set("Allow", method)
			writeError(w, http.StatusMethodNotAllowed)
			return
		}
		if r.URL.RawQuery != "" || r.URL.ForceQuery || method == http.MethodGet && (r.ContentLength != 0 || len(r.TransferEncoding) != 0) {
			writeError(w, http.StatusBadRequest)
			return
		}
		wrapped.ServeHTTP(w, r)
	}), nil
}

func (m *Monitor) authorized(w http.ResponseWriter, ctx context.Context, p identity.Principal) bool {
	revision, err := m.cfg.Revision(ctx, p)
	if err != nil {
		writeError(w, http.StatusServiceUnavailable)
		return false
	}
	if revision != p.Revision {
		writeError(w, http.StatusUnauthorized)
		return false
	}
	if err := m.cfg.Access(ctx, p, m.cfg.ApplicationID).Err(); err != nil {
		code := http.StatusServiceUnavailable
		var status interface{ HTTPStatus() int }
		if errors.As(err, &status) {
			code = status.HTTPStatus()
		}
		writeError(w, code)
		return false
	}
	if _, ok := identity.From(ctx); !ok || ctx.Err() != nil {
		writeError(w, http.StatusUnauthorized)
		return false
	}
	return true
}

func (m *Monitor) read(w http.ResponseWriter, r *http.Request) {
	p, ok := identity.From(r.Context())
	if !ok {
		writeError(w, http.StatusUnauthorized)
		return
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	if err := json.NewEncoder(w).Encode(m.snapshot(p.Tenant)); err != nil {
		return // Headers may already be committed.
	}
}

func (m *Monitor) snapshot(tenant string) Snapshot {
	s := m.server.Status()
	draining := m.server.Draining()
	snapshot := Snapshot{
		ApplicationID:      m.cfg.ApplicationID,
		Ready:              s.Ready && !draining,
		Degraded:           s.Degraded,
		ObservedAt:         s.ObservedAt,
		ActiveHTTPRequests: s.ActiveStreams,
		ActiveSSE:          s.ActiveSSE,
		Checks:             s.Checks,
		UnhealthyChecks:    s.UnhealthyChecks,
		DroppedLogs:        s.DroppedLogs,
		Draining:           draining,
		Subscribers:        m.subscribers.Load(),
		Activity:           m.cfg.Activity.Recent(tenant, 16),
	}
	if m.cfg.RPC != nil {
		var totals Calls
		for _, call := range m.cfg.RPC.Snapshot() {
			totals.Requests += call.Requests
			totals.Errors += call.Errors
			totals.InFlight += call.InFlight
		}
		snapshot.RPC = &totals
	}
	if m.cfg.Render != nil {
		pressure := m.cfg.Render.Pressure()
		snapshot.Render = &pressure
	}
	return snapshot
}

func (m *Monitor) live() (http.Handler, error) {
	guard, err := delivery.New(m.cfg.Revision, func(ctx context.Context, p identity.Principal, _ *rpc.Call) error {
		return m.cfg.Access(ctx, p, m.cfg.ApplicationID).Err()
	}, 3*time.Second)
	if err != nil {
		return nil, err
	}
	reg := rpc.NewRegistry()
	proc := Stream(reg)
	binding := rpc.NewBinding(reg)
	rpc.HandleStream(binding, proc, m.send)
	binding.Activate()
	options := append(guard.HTTPOptions(), rpc.WithStreamMaxBuffer(1), rpc.WithStreamWriteTimeout(5*time.Second))
	handler := binding.HTTPHandler(options...)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Validate the tiny input before taking a subscription slot. A JSON
		// decoder targeting struct{} would silently ignore changed scope.
		body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 64))
		var input map[string]json.RawMessage
		if err != nil || json.Unmarshal(body, &input) != nil || input == nil || len(input) != 0 {
			writeError(w, http.StatusBadRequest)
			return
		}
		if !m.subscribe() {
			writeError(w, http.StatusServiceUnavailable)
			return
		}
		defer m.subscribers.Add(-1)
		// The caller cannot choose another procedure or a resource.
		req := r.Clone(r.Context())
		req.URL.Path = "/_fw/rpc/" + proc.Name()
		req.URL.RawPath = ""
		req.Body = io.NopCloser(bytes.NewReader(body))
		handler.ServeHTTP(w, req)
	}), nil
}

func (m *Monitor) subscribe() bool {
	for {
		n := m.subscribers.Load()
		if n >= int64(m.cfg.MaxSubscribers) {
			return false
		}
		if m.subscribers.CompareAndSwap(n, n+1) {
			return true
		}
	}
}

func (m *Monitor) send(ctx context.Context, _ struct{}, w *rpc.StreamWriter[Snapshot]) error {
	p, ok := identity.From(ctx)
	if !ok {
		return identity.Unauthenticated().Err()
	}
	ticker := time.NewTicker(m.cfg.Interval)
	defer ticker.Stop()
	for {
		if err := w.Send(m.snapshot(p.Tenant)); err != nil {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

func writeError(w http.ResponseWriter, status int) {
	w.Header().Set("Cache-Control", "private, no-store")
	http.Error(w, http.StatusText(status), status)
}
