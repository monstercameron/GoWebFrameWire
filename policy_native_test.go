//go:build !js || !wasm

package wire

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/monstercameron/GoWebFrameWerks/app"
	"github.com/monstercameron/GoWebFrameWerks/rpc"
	"github.com/monstercameron/GoWebFrameWire/identity"
)

func TestAnonymousLoginLimits(t *testing.T) {
	reg := rpc.NewRegistry()
	login := rpc.Action[int, int](reg, "account.login")
	op := limitTestOperation(t, login.Name())
	calls := 0
	handle := WithPublicProcedure(login, func(ctx context.Context, n int) (int, error) {
		if _, ok := identity.From(ctx); ok {
			t.Error("public login inherited identity")
		}
		if _, ok := ctx.Deadline(); !ok {
			t.Error("missing login deadline")
		}
		calls++
		return n, nil
	})
	auth := WithAuthenticator("app-a", limitAuthenticator{principal: identity.Principal{Issuer: "issuer", Subject: "caller", ExpiresAt: time.Now().Add(time.Hour)}})
	var keys []string
	quota := quotaFunc(func(ctx context.Context, key string) (bool, time.Duration, error) {
		if _, ok := identity.From(ctx); ok {
			t.Error("public quota inherited identity")
		}
		keys = append(keys, key)
		return true, 0, nil
	})
	rate := rpc.NewRateLimiter(rpc.RateLimitConfig{RatePerSec: 0.001, Burst: 1, MaxKeys: 10})
	for _, options := range [][]Option{
		{WithLimits(op, WithQuota(PerClient, quota))},
		{auth, WithLimits(op, WithRate(PerTenant, rate))},
		{auth, WithLimits(op, WithQuota(PerSubject, quota))},
		{auth, WithLimits(op, WithQuota(PerAgent, quota))},
	} {
		if _, err := New(append([]Option{WithRegistry(reg), handle}, options...)...); err == nil {
			t.Fatal("accepted incomplete public policy")
		}
	}
	s, err := New(WithLimits(op, WithRate(PerClient, rate), WithQuota(PerClient, quota), WithTimeout(time.Minute)), handle, WithRegistry(reg), auth)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Protect(op, http.NotFoundHandler()); err == nil {
		t.Fatal("public operation became a protected declaration")
	}
	h := s.Wrap(s.Binding().HTTPHandler())
	if _, err := rpc.Invoke[int, int](t.Context(), s.Binding(), login, 0); statusOf(err) != 503 {
		t.Fatalf("missing peer got %v, want 503", err)
	}
	resolved := app.ResolvePeer()(h)
	for _, tc := range []struct {
		addr, token string
		want        int
	}{
		{"192.0.2.1:1234", "", 200}, {"192.0.2.1:4567", "Bearer fixture", 429}, {"192.0.2.2:1234", "Bearer fixture", 200},
	} {
		req := httptest.NewRequest("POST", "https://example.test/_fw/rpc/account.login", strings.NewReader("1"))
		req.RemoteAddr = tc.addr
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Origin", "https://example.test")
		if tc.token != "" {
			req.Header.Set("Authorization", tc.token)
		}
		w := httptest.NewRecorder()
		resolved.ServeHTTP(w, req)
		if w.Code != tc.want {
			t.Errorf("%s got %d %s, want %d", tc.addr, w.Code, w.Body.String(), tc.want)
		}
	}
	if calls != 2 || len(keys) != 2 || keys[0] != encodeLimitKey("app-a", op.Name(), "1", "192.0.2.1") || keys[1] != encodeLimitKey("app-a", op.Name(), "1", "192.0.2.2") {
		t.Fatalf("login calls %d, quota keys %v", calls, keys)
	}
}

func TestSharedCapacityAndQueueDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a, b := limitTestOperation(t, "read.one"), limitTestOperation(t, "read.two")
		pool := rpc.NewConcurrencyLimiter(rpc.ConcurrencyConfig{MaxInFlight: 1, MaxQueue: 1, QueueTimeout: time.Minute})
		allow := func(context.Context, identity.Principal) identity.Outcome { return identity.Allow() }
		s, err := New(WithAuthenticator("app-a", limitAuthenticator{principal: identity.Principal{Issuer: "issuer", Subject: "caller", ExpiresAt: time.Now().Add(time.Hour)}}),
			WithOperation(a, allow), WithOperation(b, allow),
			WithLimits(a, WithConcurrency(pool)), WithLimits(b, WithConcurrency(pool), WithTimeout(3*time.Second)))
		if err != nil {
			t.Fatal(err)
		}
		ctx := limitTestContext(t, s, false)
		_, release, err := s.admit(ctx, a)
		if err != nil {
			t.Fatal(err)
		}
		defer release()
		for _, tc := range []struct{ parent, want time.Duration }{{time.Minute, 3 * time.Second}, {time.Second, time.Second}} {
			started := time.Now()
			parent, cancel := context.WithTimeout(ctx, tc.parent)
			_, free, err := s.admit(parent, b)
			cancel()
			if free != nil {
				free()
			}
			if !errors.Is(err, context.DeadlineExceeded) || time.Since(started) != tc.want || pool.InFlight() != 1 {
				t.Fatalf("queued call got %v after %v with %d slots, want deadline after %v and one slot", err, time.Since(started), pool.InFlight(), tc.want)
			}
		}
		release()
		_, free, err := s.admit(ctx, b)
		if err != nil {
			t.Fatal(err)
		}
		free()
		if pool.InFlight() != 0 {
			t.Fatal("leaked shared slot")
		}
	})
}

func TestCombinedQuotaRequiresAllDimensionsBeforeDebit(t *testing.T) {
	op := limitTestOperation(t, "items.read")
	var keys []string
	quota := quotaFunc(func(_ context.Context, key string) (bool, time.Duration, error) {
		keys = append(keys, key)
		return true, 0, nil
	})
	s := limitTestServer(t, op, WithQuota(PerTenant, quota), WithQuota(PerSubject, quota), WithQuota(PerAgent, quota))
	ctx := limitTestContext(t, s, false)
	user, err := s.principal(ctx)
	if err != nil {
		t.Fatal(err)
	}
	user.ClientID = ""
	if _, _, err := s.admit(s.bind(ctx, user, nil, false), op); statusOf(err) != 503 || len(keys) != 0 {
		t.Fatalf("incomplete agent got %v and %d debits, want unavailable before any debit", err, len(keys))
	}
	_, release, err := s.admit(ctx, op)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	want := []string{
		encodeLimitKey("app-a", op.Name(), "2", "tenant-1"),
		encodeLimitKey("app-a", op.Name(), "3", "tenant-1", "issuer-1", "subject-1"),
		encodeLimitKey("app-a", op.Name(), "4", "tenant-1", "issuer-1", "subject-1", "agent-1"),
	}
	if !slices.Equal(keys, want) {
		t.Fatalf("quota keys got %v, want %v", keys, want)
	}
}
