//go:build !js || !wasm

package operator

import (
	"context"
	"errors"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/monstercameron/GoWebFrameWerks/app"
	"github.com/monstercameron/GoWebFrameWire/identity"
	"github.com/monstercameron/GoWebFrameWire/internal/access"
)

const (
	maxActivityCapacity = 4096
	maxActivityIDBytes  = 256
	maxActivityOpBytes  = 128
)

// Activity keeps a fixed-capacity, in-memory view of recent delegated calls.
// It is not a durable audit sink. The consumer must authorize the operator
// before looking up entries. One instance belongs to one application.
type Activity struct {
	mu      sync.RWMutex
	entries []ActivityEntry
	next    int
	count   int
}

// NewActivity creates a bounded activity view with capacity in [1, 4096].
func NewActivity(capacity int) (*Activity, error) {
	if capacity < 1 || capacity > maxActivityCapacity {
		return nil, errors.New("operator: activity capacity must be between 1 and 4096")
	}
	return &Activity{entries: make([]ActivityEntry, capacity)}, nil
}

// Record stores a safe summary only when ctx contains a live, verified
// delegated identity and a valid server request ID. It does not persist data.
func (a *Activity) Record(ctx context.Context, operation identity.Operation, outcome ActivityOutcome) error {
	if a == nil || len(a.entries) == 0 {
		return errors.New("operator: uninitialized activity")
	}
	name := operation.Name()
	if !validActivityOutcome(outcome) || name == "" || len(name) > maxActivityOpBytes {
		return errors.New("operator: invalid activity operation or outcome")
	}
	p, ok := identity.From(ctx)
	if !ok || !p.Delegated {
		return errors.New("operator: verified delegated identity is required")
	}
	requestID := app.RequestIDFromContext(ctx)
	if !access.SafeRequestID(requestID) || !validActivityID(p.Tenant) || !validActivityID(p.Subject) || !validActivityID(p.ClientID) {
		return errors.New("operator: activity identity or request ID is invalid")
	}
	entry := ActivityEntry{
		Tenant: strings.Clone(p.Tenant), Subject: strings.Clone(p.Subject), ClientID: strings.Clone(p.ClientID),
		Operation: strings.Clone(name), Outcome: outcome, RequestID: strings.Clone(requestID), RecordedAt: time.Now(),
	}
	a.mu.Lock()
	a.entries[a.next] = entry
	a.next = (a.next + 1) % len(a.entries)
	if a.count < len(a.entries) {
		a.count++
	}
	a.mu.Unlock()
	return nil
}

// Recent returns independent entries newest first, filtered by tenant before
// applying limit. A non-positive limit returns an empty slice.
func (a *Activity) Recent(tenant string, limit int) []ActivityEntry {
	if a == nil || limit <= 0 {
		return []ActivityEntry{}
	}
	a.mu.RLock()
	defer a.mu.RUnlock()
	if limit > a.count {
		limit = a.count
	}
	result := make([]ActivityEntry, 0, limit)
	for offset := 1; offset <= a.count && len(result) < limit; offset++ {
		index := a.next - offset
		if index < 0 {
			index += len(a.entries)
		}
		entry := a.entries[index]
		if entry.Tenant != tenant {
			continue
		}
		result = append(result, entry)
	}
	return result
}

func validActivityOutcome(outcome ActivityOutcome) bool {
	switch outcome {
	case ActivitySuccess, ActivityDenied, ActivityFailed, ActivityCancelled:
		return true
	default:
		return false
	}
}

func validActivityID(value string) bool {
	if value == "" || len(value) > maxActivityIDBytes || !utf8.ValidString(value) {
		return false
	}
	for _, r := range value {
		if r < 0x21 || r == 0x7f {
			return false
		}
	}
	return true
}
