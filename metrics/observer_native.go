//go:build !js || !wasm

// Package metrics adapts GoWebFrameWerks lifecycle observations into bounded,
// per-application snapshots.
package metrics

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync/atomic"
	"time"

	"github.com/monstercameron/GoWebFrameWerks/app"
)

const (
	// MaxMethods bounds the number of registered method labels per registry.
	MaxMethods    = 128
	unknownMethod = "unknown"
)

// Outcome is one of the fixed, bounded result classes in a snapshot.
type Outcome string

const (
	// OutcomeSuccess counts renders that completed without an error or HTTP failure.
	OutcomeSuccess Outcome = "success"
	// OutcomeClientError counts HTTP 4xx responses.
	OutcomeClientError Outcome = "client_error"
	// OutcomeServerError includes failures after the response was committed.
	OutcomeServerError Outcome = "server_error"
	// OutcomeCancelled counts cancellations and expired deadlines.
	OutcomeCancelled Outcome = "cancelled"
)

// MethodSnapshot contains counters and aggregate render durations for one
// registered method. Values are copied when Snapshot is called.
type MethodSnapshot struct {
	Method        string             `json:"method"`
	Counts        map[Outcome]uint64 `json:"counts"`
	TotalDuration time.Duration      `json:"total_duration"`
	MaxDuration   time.Duration      `json:"max_duration"`
}

type counters struct {
	counts     [4]atomic.Uint64
	totalNanos atomic.Uint64
	maxNanos   atomic.Uint64
}

// Registry stores bounded SSR lifecycle metrics for one application. Its zero
// value collects all observations in the unknown bucket. Methods are safe for
// concurrent use.
type Registry struct {
	methods map[string]*counters
	unknown counters
}

// New creates an application-owned registry for up to MaxMethods registered
// method names. Names are labels supplied by the application and must be
// unique ASCII identifiers of up to 128 letters, digits, dots, underscores or
// hyphens. Request paths and request identifiers are never used
// as labels.
func New(methods ...string) (*Registry, error) {
	if len(methods) > MaxMethods {
		return nil, fmt.Errorf("metrics: method count exceeds %d", MaxMethods)
	}
	r := &Registry{methods: make(map[string]*counters, len(methods))}
	for _, method := range methods {
		if method == "" || len(method) > 128 || method == unknownMethod || strings.IndexFunc(method, invalidLabel) >= 0 {
			return nil, errors.New("metrics: invalid or reserved method label")
		}
		if _, exists := r.methods[method]; exists {
			return nil, fmt.Errorf("metrics: duplicate method %q", method)
		}
		r.methods[method] = new(counters)
	}
	return r, nil
}

func invalidLabel(r rune) bool {
	return !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '.' || r == '_' || r == '-')
}

// Observer returns a GoWebFrameWerks SSR observer bound to method. Names not
// registered with the registry share the single unknown bucket.
func (r *Registry) Observer(method string) app.Observer {
	if r == nil {
		return observer{c: &counters{}}
	}
	c, ok := r.methods[method]
	if !ok {
		c = &r.unknown
	}
	return observer{c: c}
}

// Snapshot returns an independent, method-sorted copy of the current metrics.
// Its size is at most MaxMethods+1, including the unknown bucket.
func (r *Registry) Snapshot() []MethodSnapshot {
	if r == nil {
		return nil
	}
	names := make([]string, 0, len(r.methods)+1)
	for name := range r.methods {
		names = append(names, name)
	}
	names = append(names, unknownMethod)
	sort.Strings(names)
	out := make([]MethodSnapshot, 0, len(names))
	for _, name := range names {
		c := &r.unknown
		if name != unknownMethod {
			c = r.methods[name]
		}
		counts := make(map[Outcome]uint64, 4)
		for i, outcome := range outcomes {
			counts[outcome] = c.counts[i].Load()
		}
		out = append(out, MethodSnapshot{
			Method:        name,
			Counts:        counts,
			TotalDuration: time.Duration(c.totalNanos.Load()),
			MaxDuration:   time.Duration(c.maxNanos.Load()),
		})
	}
	return out
}

var outcomes = [...]Outcome{OutcomeSuccess, OutcomeClientError, OutcomeServerError, OutcomeCancelled}

type observer struct{ c *counters }

func (o observer) OnRenderStart(ctx context.Context, _ string, _ bool) context.Context {
	return ctx
}

func (o observer) OnRenderEnd(_ context.Context, status int, dur time.Duration, err error) {
	index := outcomeIndex(status, err)
	o.c.counts[index].Add(1)
	if dur < 0 {
		dur = 0
	}
	ns := uint64(dur)
	o.c.totalNanos.Add(ns)
	for current := o.c.maxNanos.Load(); ns > current; current = o.c.maxNanos.Load() {
		if o.c.maxNanos.CompareAndSwap(current, ns) {
			break
		}
	}
}

func outcomeIndex(status int, err error) int {
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return 3
	}
	if status >= 500 || status <= 0 || (err != nil && status < 400) {
		return 2
	}
	if status >= 400 {
		return 1
	}
	return 0
}
