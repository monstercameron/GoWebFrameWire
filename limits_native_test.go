//go:build !js || !wasm

package wire

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"
	"time"

	"github.com/monstercameron/GoWebFrameWerks/app"
	"github.com/monstercameron/GoWebFrameWerks/rpc"
	"github.com/monstercameron/GoWebFrameWire/identity"
)

type limitAuthenticator struct{ principal identity.Principal }

func (a limitAuthenticator) Authenticate(_ context.Context, _ identity.Credential, audience string) (identity.Principal, identity.Outcome) {
	p := a.principal
	p.Audience = audience
	return p, identity.Allow()
}

type quotaFunc func(context.Context, string) (bool, time.Duration, error)

func (f quotaFunc) Allow(ctx context.Context, key string) (bool, time.Duration, error) {
	return f(ctx, key)
}

func limitTestOperation(t *testing.T, name string) identity.Operation {
	t.Helper()
	op, err := identity.NewOperation(name)
	if err != nil {
		t.Fatal(err)
	}
	return op
}

func limitTestServer(t *testing.T, op identity.Operation, opts ...LimitOption) *Server {
	t.Helper()
	option := WithLimits(op, opts...)
	s, err := New(WithAuthenticator("app-a", limitAuthenticator{principal: identity.Principal{
		Subject: "subject-1", Issuer: "issuer-1", Tenant: "tenant-1", ClientID: "agent-1", ExpiresAt: time.Now().Add(time.Hour),
	}}), WithOperation(op, func(context.Context, identity.Principal) identity.Outcome { return identity.Allow() }), option)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Shutdown(context.Background()) })
	return s
}

func limitTestContext(t *testing.T, s *Server, withPeer bool) context.Context {
	t.Helper()
	ctx, err := s.Authenticate(context.Background(), mustCredential(t), "app-a")
	if err != nil {
		t.Fatal(err)
	}
	if !withPeer {
		return ctx
	}
	var got context.Context
	next := http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) { got = r.Context() })
	app.ResolvePeer()(next).ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "http://example.test", nil).WithContext(ctx))
	return got
}

func mustCredential(t *testing.T) identity.Credential {
	t.Helper()
	credential, err := identity.NewCredential(http.Header{"Authorization": {"Bearer test"}})
	if err != nil {
		t.Fatal(err)
	}
	return credential
}

func TestWithLimitsValidation(t *testing.T) {
	op := limitTestOperation(t, "items.read")
	limiter := rpc.NewRateLimiter(rpc.RateLimitConfig{RatePerSec: 1, Burst: 1})
	concurrency := rpc.NewConcurrencyLimiter(rpc.ConcurrencyConfig{MaxInFlight: 1})
	quota := quotaFunc(func(context.Context, string) (bool, time.Duration, error) { return true, 0, nil })

	tests := []struct {
		name    string
		options []Option
		wantErr bool
	}{
		{"valid scoped rules", []Option{WithLimits(op, WithRate(PerClient, limiter), WithQuota(PerTenant, quota), WithConcurrency(concurrency), WithTimeout(time.Second))}, false},
		{"zero operation", []Option{WithLimits(identity.Operation{}, WithRate(PerClient, limiter))}, true},
		{"duplicate operation", []Option{WithLimits(op), WithLimits(op)}, true},
		{"duplicate rate scope", []Option{WithLimits(op, WithRate(PerClient, limiter), WithRate(PerClient, limiter))}, true},
		{"duplicate quota scope", []Option{WithLimits(op, WithQuota(PerTenant, quota), WithQuota(PerTenant, quota))}, true},
		{"nil rate", []Option{WithLimits(op, WithRate(PerClient, nil))}, true},
		{"nil quota", []Option{WithLimits(op, WithQuota(PerTenant, nil))}, true},
		{"typed nil quota", []Option{WithLimits(op, WithQuota(PerTenant, quotaFunc(nil)))}, true},
		{"invalid scope", []Option{WithLimits(op, WithQuota(Scope(99), quota))}, true},
		{"invalid timeout", []Option{WithLimits(op, WithTimeout(0))}, true},
		{"duplicate timeout", []Option{WithLimits(op, WithTimeout(time.Second), WithTimeout(time.Second))}, true},
		{"duplicate concurrency", []Option{WithLimits(op, WithConcurrency(concurrency), WithConcurrency(concurrency))}, true},
	}
	base := []Option{
		WithAuthenticator("app-a", limitAuthenticator{}),
		WithOperation(op, func(context.Context, identity.Principal) identity.Outcome { return identity.Allow() }),
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			options := append(slices.Clone(base), tc.options...)
			_, err := New(options...)
			if (err != nil) != tc.wantErr {
				t.Fatalf("New() error = %v, wantErr %v", err, tc.wantErr)
			}
		})
	}
}

func TestAcquireRateQuotaScopesAndFailClosed(t *testing.T) {
	op := limitTestOperation(t, "items.read")
	rate := rpc.NewRateLimiter(rpc.RateLimitConfig{RatePerSec: 0.01, Burst: 1, MaxKeys: 10})
	var quotaKey string
	quota := quotaFunc(func(_ context.Context, key string) (bool, time.Duration, error) {
		quotaKey = key
		return false, 2 * time.Second, nil
	})
	s := limitTestServer(t, op, WithRate(PerClient, rate), WithQuota(PerSubject, quota))
	ctx := limitTestContext(t, s, true)
	_, release, err := s.acquire(ctx, op)
	if err == nil {
		release()
		t.Fatal("acquire() error = nil, want quota denial")
	}
	if got := statusOf(err); got != http.StatusTooManyRequests {
		t.Fatalf("statusOf(err) = %d, want %d", got, http.StatusTooManyRequests)
	}
	if got := err.(interface{ ResponseHeaders() http.Header }).ResponseHeaders().Get("Retry-After"); got != "2" {
		t.Fatalf("Retry-After = %q, want 2", got)
	}
	if quotaKey == "" || quotaKey != encodeLimitKey("app-a", op.Name(), "3", "tenant-1", "issuer-1", "subject-1") {
		t.Fatalf("quota key = %q, want an unambiguous app/operation/tenant/issuer/subject key", quotaKey)
	}

	noPeer := limitTestServer(t, limitTestOperation(t, "items.client"), WithRate(PerClient, rpc.NewRateLimiter(rpc.RateLimitConfig{})))
	_, _, err = noPeer.acquire(limitTestContext(t, noPeer, false), limitTestOperation(t, "items.client"))
	if err == nil || statusOf(err) != http.StatusServiceUnavailable {
		t.Fatalf("acquire() missing peer error = %v, want 503", err)
	}
}

func TestAcquireConcurrencyReleaseAndDeadline(t *testing.T) {
	op := limitTestOperation(t, "items.write")
	limiter := rpc.NewConcurrencyLimiter(rpc.ConcurrencyConfig{MaxInFlight: 1})
	s := limitTestServer(t, op, WithConcurrency(limiter), WithTimeout(20*time.Millisecond))
	ctx := limitTestContext(t, s, false)
	budget, release, err := s.acquire(ctx, op)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.acquire(ctx, op); err == nil || statusOf(err) != http.StatusServiceUnavailable {
		t.Fatalf("second acquire() error = %v, want 503", err)
	}
	if _, ok := budget.Deadline(); !ok {
		t.Fatal("acquired context has no deadline")
	}
	release()
	release()
	if got := limiter.InFlight(); got != 0 {
		t.Fatalf("InFlight() = %d, want 0 after idempotent release", got)
	}

	short, cancel := context.WithDeadline(ctx, time.Now().Add(-time.Second))
	defer cancel()
	_, _, err = s.acquire(short, op)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("acquire() expired parent error = %v, want DeadlineExceeded", err)
	}
}

func TestLimitKeyComponentsAreLengthDelimited(t *testing.T) {
	if a, b := encodeLimitKey("ab", "c"), encodeLimitKey("a", "bc"); a == b {
		t.Fatalf("encoded keys collide: %q", a)
	}
}

func statusOf(err error) int {
	var source interface{ HTTPStatus() int }
	if errors.As(err, &source) {
		return source.HTTPStatus()
	}
	return 0
}
