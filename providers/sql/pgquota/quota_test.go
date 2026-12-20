package pgquota

import (
	"bytes"
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	wire "github.com/monstercameron/GoWebFrameWire"
	"github.com/monstercameron/GoWebFrameWire/identity"
	"github.com/monstercameron/GoWebFrameWire/providers/sql/postgres"
)

func TestNewValidation(t *testing.T) {
	var nilPool *sql.DB
	_, err := New(nilPool, "app", 1, time.Second)
	if err == nil {
		t.Fatal("New(nil pool) error = nil, want error")
	}
	db := new(sql.DB)
	tests := []struct {
		name      string
		namespace string
		limit     int
		window    time.Duration
	}{
		{name: "empty namespace", namespace: "", limit: 1, window: time.Second},
		{name: "spaced namespace", namespace: " app ", limit: 1, window: time.Second},
		{name: "zero limit", namespace: "app", limit: 0, window: time.Second},
		{name: "oversized limit", namespace: "app", limit: math.MaxInt64, window: time.Second},
		{name: "zero window", namespace: "app", limit: 1, window: 0},
		{name: "too small window", namespace: "app", limit: 1, window: time.Nanosecond},
		{name: "too large window", namespace: "app", limit: 1, window: 366 * 24 * time.Hour},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := New(db, tc.namespace, tc.limit, tc.window); err == nil {
				t.Fatal("New() error = nil, want error")
			}
		})
	}
}

func TestQuotaKeyHashScopesAndDelimits(t *testing.T) {
	if bytes.Equal(quotaKeyHash("app-a", "tenant"), quotaKeyHash("app-b", "tenant")) {
		t.Fatal("quotaKeyHash() collided across namespaces")
	}
	if bytes.Equal(quotaKeyHash("app", "ab|c"), quotaKeyHash("app", "a|bc")) {
		t.Fatal("quotaKeyHash() collided across key values")
	}
	if got := len(quotaKeyHash("app", "tenant")); got != 32 {
		t.Fatalf("hash length = %d, want 32", got)
	}
}

func TestAllowRejectsInvalidInputs(t *testing.T) {
	var unavailable *Quota
	if _, _, err := unavailable.Allow(context.Background(), "key"); err == nil {
		t.Fatal("Allow() on nil provider error = nil, want error")
	}
	q := &Quota{db: new(sql.DB), namespace: "app", limit: 1, window: time.Second}
	if _, _, err := q.Allow(nil, "key"); err == nil {
		t.Fatal("Allow(nil context) error = nil, want error")
	}
	for _, key := range []string{"", strings.Repeat("x", maxKeyBytes+1)} {
		if _, _, err := q.Allow(context.Background(), key); err == nil {
			t.Fatalf("Allow(key length %d) error = nil, want error", len(key))
		}
	}
}

type quotaAuthenticator struct{}

func (quotaAuthenticator) Authenticate(_ context.Context, _ identity.Credential, audience string) (identity.Principal, identity.Outcome) {
	return identity.Principal{
		Tenant: "tenant-test", Subject: "subject-test", Issuer: "issuer-test",
		Audience: audience, ExpiresAt: time.Now().Add(time.Hour),
	}, identity.Allow()
}

func TestPostgresQuotaTwoPoolsRolloverFailureAndWireStatuses(t *testing.T) {
	dsn := os.Getenv("WIRE_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("WIRE_POSTGRES_DSN is not set")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	dbA, err := postgres.Open(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = dbA.Close() })
	dbB, err := postgres.Open(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = dbB.Close() })
	// Exercise contention on the same row without exhausting the CI server's
	// client connection limit before the queries can execute.
	dbA.SetMaxOpenConns(8)
	dbB.SetMaxOpenConns(8)
	for _, statement := range []string{Schema, ExpiryIndex} {
		if _, err := dbA.ExecContext(ctx, statement); err != nil {
			t.Fatal(err)
		}
	}

	namespace := "test-" + randomSuffix(t)
	const allowance = 17
	window := time.Hour
	a, err := New(dbA, namespace, allowance, window)
	if err != nil {
		t.Fatal(err)
	}
	b, err := New(dbB, namespace, allowance, window)
	if err != nil {
		t.Fatal(err)
	}
	start := make(chan struct{})
	var wg sync.WaitGroup
	var mu sync.Mutex
	grants := 0
	errs := make([]error, 0)
	for i := 0; i < allowance*8; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			provider := a
			if i%2 != 0 {
				provider = b
			}
			allowed, _, err := provider.Allow(ctx, "tenant/subject/agent")
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				errs = append(errs, err)
			} else if allowed {
				grants++
			}
		}(i)
	}
	close(start)
	wg.Wait()
	if len(errs) != 0 {
		t.Fatalf("concurrent Allow() errors = %v", errs[0])
	}
	if grants != allowance {
		t.Fatalf("aggregate grants = %d, want %d across both pools", grants, allowance)
	}

	allowed, retryAfter, err := a.Allow(ctx, "tenant/subject/agent")
	if err != nil || allowed || retryAfter <= 0 || retryAfter > window {
		t.Fatalf("exhausted Allow() = (%t, %s, %v), want (false, positive delay <= window, nil)", allowed, retryAfter, err)
	}

	// Advance the persisted window relative to the database clock instead of
	// sleeping until an arbitrary wall-clock boundary.
	if _, err := dbB.ExecContext(ctx, `UPDATE wire_quotas SET
		window_start = window_start - interval '1 hour',
		expires_at = expires_at - interval '1 hour' WHERE key_hash=$1`,
		quotaKeyHash(namespace, "tenant/subject/agent")); err != nil {
		t.Fatal(err)
	}
	if ok, delay, err := b.Allow(ctx, "tenant/subject/agent"); err != nil || !ok || delay != 0 {
		t.Fatalf("after rollover got %v, %v, %v", ok, delay, err)
	}

	op, err := identity.NewOperation("quota.test")
	if err != nil {
		t.Fatal(err)
	}
	statusQuota, err := New(dbA, namespace+"-wire", 1, 24*time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	server, err := wire.New(
		wire.WithAuthenticator("quota-test", quotaAuthenticator{}),
		wire.WithOperation(op, func(context.Context, identity.Principal) identity.Outcome { return identity.Allow() }),
		wire.WithLimits(op, wire.WithQuota(wire.PerTenant, statusQuota)),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = server.Shutdown(context.Background()) })
	route, err := server.Protect(op, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) }))
	if err != nil {
		t.Fatal(err)
	}
	handler := server.Wrap(route)
	req := func() *httptest.ResponseRecorder {
		r := httptest.NewRequest(http.MethodGet, "http://example.test/", nil)
		r.Header.Set("Authorization", "Bearer quota-test")
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, r)
		return response
	}
	if got := req().Code; got != http.StatusNoContent {
		t.Fatalf("first Wire response = %d, want 204", got)
	}
	denied := req()
	if denied.Code != http.StatusTooManyRequests || denied.Header().Get("Retry-After") == "" {
		t.Fatalf("exhausted Wire response = (%d, Retry-After %q), want 429 with retry delay", denied.Code, denied.Header().Get("Retry-After"))
	}
	if err := dbA.Close(); err != nil {
		t.Fatal(err)
	}
	failure := req()
	if failure.Code != http.StatusServiceUnavailable {
		t.Fatalf("provider failure Wire response = %d, want 503", failure.Code)
	}
}

func randomSuffix(t *testing.T) string {
	t.Helper()
	var suffix [12]byte
	if _, err := rand.Read(suffix[:]); err != nil {
		t.Fatal(err)
	}
	return hex.EncodeToString(suffix[:])
}
