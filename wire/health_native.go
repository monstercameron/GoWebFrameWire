//go:build !js || !wasm

package wire

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/monstercameron/GoWebFrameWerks/app"
)

const healthSnapshotMaxAge = time.Second

type healthCheck struct {
	name     string
	required bool
	check    func(context.Context) error
}

// healthConfig owns the checks registered for one Wire server.
type healthConfig struct {
	checks []healthCheck
}

// healthState stores the latest credential-free readiness observation.
type healthState struct {
	mu       sync.RWMutex
	results  []app.ReadinessResult
	observed time.Time
}

func (h *healthState) observe(snapshot app.ReadinessSnapshot) {
	results := append([]app.ReadinessResult(nil), snapshot.Results...)
	h.mu.Lock()
	h.results = results
	h.observed = time.Now()
	// Werks may serve the same cached sample to several probe requests.
	for _, result := range results {
		if result.CheckedAt.Before(h.observed) {
			h.observed = result.CheckedAt
		}
	}
	h.mu.Unlock()
}

// WithRequiredCheck adds a dependency check whose failure withdraws readiness.
func WithRequiredCheck(name string, check func(context.Context) error) Option {
	return withHealthCheck(name, check, true)
}

// WithOptionalCheck adds a dependency check whose failure marks status degraded.
func WithOptionalCheck(name string, check func(context.Context) error) Option {
	return withHealthCheck(name, check, false)
}

func withHealthCheck(name string, check func(context.Context) error, required bool) Option {
	return func(c *config) error {
		if name == "" {
			return errors.New("wire: missing health check name")
		}
		if check == nil {
			return errors.New("wire: missing health check")
		}
		for _, existing := range c.health.checks {
			if existing.name == name {
				return errors.New("wire: duplicate health check name")
			}
		}
		// A timed-out provider may still be returning. Never start a second
		// invocation while the first is outstanding, even across handlers.
		var running atomic.Bool
		bounded := func(ctx context.Context) (err error) {
			if !running.CompareAndSwap(false, true) {
				return errors.New("wire: previous health check is still running")
			}
			defer running.Store(false)
			defer func() {
				if recover() != nil {
					err = errors.New("wire: health check failed")
				}
			}()
			return check(ctx)
		}
		c.health.checks = append(c.health.checks, healthCheck{name: name, required: required, check: bounded})
		return nil
	}
}

// HealthOptions returns Werks handler options that install dependency checks,
// drain-aware readiness, and status observation. The host chooses probe paths
// with app.WithHealthChecks; Wire does not register competing HTTP routes.
func (s *Server) HealthOptions() []app.HandlerOption {
	if s == nil {
		return nil
	}
	checks := make([]app.ReadinessCheck, 0, len(s.cfg.health.checks))
	for _, check := range s.cfg.health.checks {
		checks = append(checks, app.ReadinessCheck{
			Name:     check.name,
			Required: check.required,
			Check:    check.check,
		})
	}
	return []app.HandlerOption{
		app.WithReadinessChecks(checks...),
		app.WithDraining(s.Draining),
		app.WithReadinessObserver(s.health.observe),
	}
}

// Status returns a credential-free snapshot of readiness and admitted HTTP
// requests. A missing or expired readiness observation is reported as unready.
func (s *Server) Status() Status {
	if s == nil || s.idle == nil {
		return Status{}
	}
	s.mu.Lock()
	active := len(s.requests)
	draining := s.draining
	s.mu.Unlock()

	s.health.mu.RLock()
	results := append([]app.ReadinessResult(nil), s.health.results...)
	observed := s.health.observed
	s.health.mu.RUnlock()

	status := Status{
		Ready:         len(s.cfg.health.checks) == 0,
		ObservedAt:    observed,
		ActiveStreams: active,
	}
	if s.cfg.activeSSE != nil {
		status.ActiveSSE = s.cfg.activeSSE.Load()
	}
	if s.logs != nil {
		status.DroppedLogs = s.logs.Dropped()
	}
	if len(s.cfg.health.checks) > 0 {
		status.Checks = len(s.cfg.health.checks)
		status.Ready = true
		byName := make(map[string]app.ReadinessResult, len(results))
		for _, result := range results {
			byName[result.Name] = result
		}
		for _, check := range s.cfg.health.checks {
			result, ok := byName[check.name]
			if !ok || check.required != result.Required || !result.Ready || time.Since(result.CheckedAt) >= healthSnapshotMaxAge {
				status.UnhealthyChecks++
				if check.required {
					status.Ready = false
				} else {
					status.Degraded = true
				}
			}
		}
	}
	if draining {
		status.Ready = false
	}
	return status
}

// Status is the latest credential-free observation of this server.
type Status struct {
	Ready      bool
	Degraded   bool
	ObservedAt time.Time
	// ActiveStreams is the legacy count of tracked requests, including HTTP.
	ActiveStreams int
	// ActiveSSE counts currently executing WithStream handlers.
	ActiveSSE int64
	// Checks counts configured readiness dependencies.
	Checks int
	// UnhealthyChecks includes missing, stale and failed observations.
	UnhealthyChecks int
	DroppedLogs     uint64
}
