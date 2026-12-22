// Package dependency provides initiating-call policies for external dependencies.
package dependency

import (
	"context"
	"errors"
	"math/rand/v2"
	"net/http"
	"time"

	"github.com/monstercameron/GoWebFrameWerks/rpc"
)

// ErrCircuitOpen is returned when the configured Werks breaker denies a call.
var ErrCircuitOpen = errors.New("dependency circuit is open")

// Policy configures one dependency call. A zero value performs one attempt.
// Share a breaker and budget only within one dependency. Any custom
// callbacks must be safe for concurrent use when sharing a Policy.
type Policy struct {
	// MaxAttempts includes the initial call. Values are clamped to 1–10.
	MaxAttempts int
	// ReplaySafe must be true before MaxAttempts can exceed one.
	ReplaySafe bool
	// Breaker and Budget are Werks-owned resilience primitives shared by callers
	// for one app and upstream. A breaker admission covers the complete call.
	Breaker *rpc.CircuitBreaker
	Budget  *rpc.RetryBudget
	// Retryable decides whether an error is eligible for another attempt.
	// Without it, only HTTP 429 and 5xx errors are retried.
	Retryable func(error) bool
	// RetryAfter extracts the upstream Retry-After value from an error.
	RetryAfter func(error) string
	// BaseDelay is the initial exponential backoff, defaulting to 50ms.
	BaseDelay time.Duration
	// MaxDelay caps exponential backoff, defaulting to 30s.
	MaxDelay time.Duration
}

// Do calls one external dependency. Retries require a shared context deadline,
// ReplaySafe and a Werks budget. The caller must own all retries, respect ctx
// and recreate the request body for each attempt. Never wrap an already
// retrying client. The breaker observes one result for the complete call.
func Do[T any](ctx context.Context, policy Policy, call func(context.Context) (T, error)) (T, error) {
	var zero T
	if call == nil {
		return zero, errors.New("dependency call is nil")
	}
	if ctx == nil {
		return zero, errors.New("dependency context is nil")
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	if policy.Breaker != nil && !policy.Breaker.Allow() {
		return zero, ErrCircuitOpen
	}
	// Settle every admitted probe, including a cancelled half-open request.
	healthy := false
	if policy.Breaker != nil {
		defer func() {
			if healthy {
				policy.Breaker.RecordSuccess()
			} else {
				policy.Breaker.RecordFailure()
			}
		}()
	}
	if policy.Budget != nil {
		policy.Budget.RecordRequest()
	}
	attempts := 1
	deadline, bounded := ctx.Deadline()
	if bounded && policy.ReplaySafe && policy.Budget != nil {
		attempts = min(10, max(1, policy.MaxAttempts))
	}
	for attempt := 1; ; attempt++ {
		out, err := call(ctx)
		if err == nil {
			healthy = true
			return out, nil
		}
		var status interface{ HTTPStatus() int }
		code := 0
		if errors.As(err, &status) {
			code = status.HTTPStatus()
		}
		healthy = code >= 400 && code < 500 && code != http.StatusTooManyRequests
		if ctx.Err() != nil {
			return zero, errors.Join(ctx.Err(), err)
		}
		if attempt >= attempts || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return zero, err
		}
		retry := code == http.StatusTooManyRequests || (code >= 500 && code <= 599)
		if policy.Retryable != nil {
			retry = policy.Retryable(err)
		}
		if !retry {
			return zero, err
		}
		delay := backoff(policy, attempt)
		if policy.RetryAfter != nil {
			if minimum, ok := rpc.ParseRetryAfter(policy.RetryAfter(err), time.Now()); ok {
				delay = max(delay, minimum)
			}
		}
		if delay >= time.Until(deadline) || !policy.Budget.AllowRetry() {
			return zero, err
		}
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return zero, errors.Join(ctx.Err(), err)
		case <-timer.C:
		}
		if ctx.Err() != nil {
			return zero, errors.Join(ctx.Err(), err)
		}
	}
}

// Equal jitter prevents synchronized retries while keeping a positive floor.
func backoff(p Policy, attempt int) time.Duration {
	delay, limit := p.BaseDelay, p.MaxDelay
	if delay <= 0 {
		delay = 50 * time.Millisecond
	}
	if limit <= 0 {
		limit = 30 * time.Second
	}
	delay = min(delay, limit)
	for i := 1; i < attempt; i++ {
		delay += min(delay, limit-delay)
	}
	return delay - rand.N(delay/2+1)
}
