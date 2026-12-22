package dependency

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"testing/synctest"
	"time"

	"github.com/monstercameron/GoWebFrameWerks/rpc"
)

func retryPolicy() Policy {
	return Policy{MaxAttempts: 2, ReplaySafe: true, Budget: rpc.NewRetryBudget(rpc.BudgetConfig{MinRetriesPerSec: 100}), BaseDelay: time.Second}
}

func TestDoDelay(t *testing.T) {
	for _, tc := range []struct {
		name, header     string
		minimum, maximum time.Duration
		calls            int
	}{
		{"delta", "4", 4 * time.Second, 4 * time.Second, 2},
		{"date", "", 7 * time.Second, 7 * time.Second, 2},
		{"jitter", "later", time.Second / 2, time.Second, 2},
		{"deadline", "10", 0, 0, 1},
		{"overflow", "999999999999999999999999", 0, 0, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
				defer cancel()
				start := time.Now()
				p := retryPolicy()
				p.RetryAfter = func(error) string {
					if tc.header == "" {
						return start.Add(7 * time.Second).UTC().Format(http.TimeFormat)
					}
					return tc.header
				}
				calls := 0
				failure := &rpc.StatusError{Status: 503}
				out, err := Do(ctx, p, func(context.Context) (int, error) {
					calls++
					if calls == 1 {
						return 0, failure
					}
					return 42, nil
				})
				elapsed := time.Since(start)
				if calls != tc.calls || elapsed < tc.minimum || elapsed > tc.maximum {
					t.Fatalf("calls=%d elapsed=%v, want %d in [%v,%v]", calls, elapsed, tc.calls, tc.minimum, tc.maximum)
				}
				if tc.calls == 1 && !errors.Is(err, failure) || tc.calls == 2 && (err != nil || out != 42) {
					t.Fatalf("Do returned %d, %v", out, err)
				}
			})
		})
	}
}

func TestRetryPrerequisites(t *testing.T) {
	for _, tc := range []struct {
		name      string
		configure func(*Policy)
		bounded   bool
		code      int
	}{
		{"default", func(p *Policy) { *p = Policy{} }, true, 503},
		{"unsafe write", func(p *Policy) { p.ReplaySafe = false }, true, 503},
		{"no budget", func(p *Policy) { p.Budget = nil }, true, 503},
		{"no deadline", func(*Policy) {}, false, 503},
		{"caller error", func(*Policy) {}, true, 400},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := retryPolicy()
			tc.configure(&p)
			ctx := context.Background()
			if tc.bounded {
				var cancel context.CancelFunc
				ctx, cancel = context.WithTimeout(ctx, time.Minute)
				defer cancel()
			}
			calls := 0
			failure := &rpc.StatusError{Status: tc.code}
			_, err := Do(ctx, p, func(context.Context) (int, error) { calls++; return 0, failure })
			if calls != 1 || !errors.Is(err, failure) {
				t.Fatalf("calls=%d err=%v, want one failure", calls, err)
			}
		})
	}
}

func TestDoZeroPolicyAndNilContext(t *testing.T) {
	calls := 0
	got, err := Do(context.Background(), Policy{}, func(context.Context) (int, error) {
		calls++
		return 7, nil
	})
	if err != nil || got != 7 || calls != 1 {
		t.Fatalf("Do() = (%d, %v), calls=%d; want (7, nil), calls=1", got, err, calls)
	}
	if _, err := Do[int](nil, Policy{}, func(context.Context) (int, error) {
		t.Fatal("call ran with nil context")
		return 0, nil
	}); err == nil {
		t.Fatal("Do with nil context succeeded")
	}
}

func TestCancellationAndBreakerIsolation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		p := retryPolicy()
		p.Breaker = rpc.NewCircuitBreaker(rpc.BreakerConfig{FailureThreshold: 1, ResetTimeout: time.Second})
		failure := &rpc.StatusError{Status: 503}
		calls := 0
		time.AfterFunc(time.Millisecond, cancel)
		_, err := Do(ctx, p, func(context.Context) (int, error) { calls++; return 0, failure })
		if !errors.Is(err, context.Canceled) || !errors.Is(err, failure) || calls != 1 {
			t.Fatalf("calls=%d err=%v, want cancellation preserving failure", calls, err)
		}
		success := func(context.Context) (int, error) { return 42, nil }
		if _, err := Do(t.Context(), p, success); !errors.Is(err, ErrCircuitOpen) {
			t.Fatalf("open breaker error=%v", err)
		}
		if _, err := Do(t.Context(), retryPolicy(), success); err != nil {
			t.Fatalf("independent dependency: %v", err)
		}
		<-time.After(time.Second)
		if _, err := Do(t.Context(), p, success); err != nil || p.Breaker.State() != rpc.BreakerClosed {
			t.Fatalf("probe error=%v, state=%v", err, p.Breaker.State())
		}
	})
}
