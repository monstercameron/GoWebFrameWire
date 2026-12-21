package webhook

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/monstercameron/GoWebFrameWire/providers/sql/pgjob"
	"github.com/monstercameron/GoWebFrameWire/providers/sql/sqlite"
)

func FuzzDecodeCallback(f *testing.F) {
	f.Add([]byte("event-1\nintent-1\n1\npaid\nref-1"))
	f.Add([]byte("event-1\nintent-1\n0\npaid\nref-1"))
	f.Add([]byte{0xff, '\n'})
	f.Fuzz(func(t *testing.T, raw []byte) {
		if len(raw) > 1<<20 {
			t.Skip()
		}
		var event callback
		_ = decodeCallback(raw, &event)
	})
}

func TestLostResponseReconcilesByStableKey(t *testing.T) {
	ctx := context.Background()
	pool := openPool(t, filepath.Join(t.TempDir(), "payments.db"))
	applySchema(t, ctx, pool)
	provider := NewFakeProvider()
	service, err := New(pool, provider)
	if err != nil {
		t.Fatal(err)
	}
	if err := service.CreateIntent(ctx, "intent-1", "order-42-charge-v1", 1250); err != nil {
		t.Fatal(err)
	}
	provider.LoseNextResponse()
	if err := service.Attempt(ctx, "intent-1"); err == nil {
		t.Fatal("Attempt returned nil after simulated lost response")
	}
	var state, key string
	if err := pool.QueryRowContext(ctx, `SELECT state, idempotency_key FROM payment_intents WHERE intent_id = ?`, "intent-1").Scan(&state, &key); err != nil {
		t.Fatal(err)
	}
	if state != Pending || key != "order-42-charge-v1" {
		t.Fatalf("got state/key %q/%q, want %q/%q", state, key, Pending, "order-42-charge-v1")
	}
	settled, err := service.Reconcile(ctx, "intent-1")
	if err != nil || !settled {
		t.Fatalf("got reconciliation %v, %v; want true, nil", settled, err)
	}
	if err := service.Attempt(ctx, "intent-1"); err != nil {
		t.Fatal(err)
	}
	if err := service.markPaid(ctx, "intent-1", key, "fake-intent-1"); err != nil {
		t.Fatal(err)
	}
	if err := service.markPaid(ctx, "intent-1", key, "different"); !errors.Is(err, errConflictingEvent) {
		t.Fatalf("conflicting provider result got %v, want conflict", err)
	}
	if got := provider.chargeCount(); got != 1 {
		t.Fatalf("got %d provider effects, want 1", got)
	}
}

func TestLostResponseAfterProviderForgetsKey(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "payments.db")
	pool := openPool(t, path)
	applySchema(t, ctx, pool)
	provider := NewFakeProvider()
	first, err := New(pool, provider)
	if err != nil {
		t.Fatal(err)
	}
	if err := first.CreateIntent(ctx, "order", "stable-key", 1250); err != nil {
		t.Fatal(err)
	}
	provider.LoseNextResponse()
	if err := first.Attempt(ctx, "order"); !errors.Is(err, pgjob.ErrStop) || provider.chargeCount() != 1 {
		t.Fatalf("initial attempt got %v and %d charges, want stop after one charge", err, provider.chargeCount())
	}

	// Simulate a restart after the provider has discarded its key history.
	forgotten := NewFakeProvider()
	second, err := New(openPool(t, path), forgotten)
	if err != nil {
		t.Fatal(err)
	}
	if paid, err := second.Reconcile(ctx, "order"); err != nil || paid {
		t.Fatalf("lookup got %v, %v, want unresolved", paid, err)
	}
	if err := second.Attempt(ctx, "order"); !errors.Is(err, pgjob.ErrStop) || forgotten.chargeCount() != 0 {
		t.Fatalf("second attempt got %v and %d new charges, want a stop and no charge", err, forgotten.chargeCount())
	}
}

func TestReplicasReserveOnlyOneDispatch(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "payments.db")
	pool := openPool(t, path)
	applySchema(t, ctx, pool)
	// Independent provider histories expose duplicate sends even when the
	// provider would normally return an existing reference for the same key.
	a, b := NewFakeProvider(), NewFakeProvider()
	a.LoseNextResponse()
	b.LoseNextResponse()
	first, err := New(pool, a)
	if err != nil {
		t.Fatal(err)
	}
	second, err := New(openPool(t, path), b)
	if err != nil {
		t.Fatal(err)
	}
	if err := first.CreateIntent(ctx, "order", "stable-key", 1250); err != nil {
		t.Fatal(err)
	}
	start := make(chan struct{})
	results := make(chan error, 2)
	for _, service := range []*Service{first, second} {
		go func() {
			<-start
			results <- service.Attempt(ctx, "order")
		}()
	}
	close(start)
	for range 2 {
		if err := <-results; !errors.Is(err, pgjob.ErrStop) {
			t.Errorf("Attempt got %v, want terminal stop", err)
		}
	}
	if got := a.chargeCount() + b.chargeCount(); got != 1 {
		t.Fatalf("got %d effects across replicas, want one", got)
	}
}

func TestWebhookTwoPoolsDuplicateAlteredStaleAndFailure(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "payments.db")
	poolA := openPool(t, path)
	poolB := openPool(t, path)
	applySchema(t, ctx, poolA)
	provider := NewFakeProvider()
	serviceA, err := New(poolA, provider)
	if err != nil {
		t.Fatal(err)
	}
	serviceB, err := New(poolB, provider)
	if err != nil {
		t.Fatal(err)
	}
	if err := serviceA.CreateIntent(ctx, "intent-2", "order-43-charge-v1", 2300); err != nil {
		t.Fatal(err)
	}
	now := time.Unix(1_800_000_000, 0)
	secret := []byte("test-only webhook secret")
	handlerA := serviceA.WebhookHandler(secret, 5*time.Minute, func() time.Time { return now })
	handlerB := serviceB.WebhookHandler(secret, 5*time.Minute, func() time.Time { return now })
	body := []byte("event-1\nintent-2\n7\npaid\nprovider-ref-2")
	var wg sync.WaitGroup
	statuses := make(chan int, 2)
	for _, handler := range []http.Handler{handlerA, handlerB} {
		wg.Add(1)
		go func(h http.Handler) {
			defer wg.Done()
			recorder := signedRequest(t, h, secret, now, body)
			statuses <- recorder.Code
		}(handler)
	}
	wg.Wait()
	close(statuses)
	for status := range statuses {
		if status != http.StatusNoContent {
			t.Fatalf("got duplicate delivery status %d, want %d", status, http.StatusNoContent)
		}
	}
	var count int
	if err := poolA.QueryRowContext(ctx, `SELECT COUNT(*) FROM payment_webhook_events`).Scan(&count); err != nil || count != 1 {
		t.Fatalf("got event rows %d, err %v; want 1, nil", count, err)
	}
	var state, reference string
	var sequence int64
	if err := poolB.QueryRowContext(ctx, `SELECT state, provider_ref, last_event_sequence FROM payment_intents WHERE intent_id = ?`, "intent-2").Scan(&state, &reference, &sequence); err != nil {
		t.Fatal(err)
	}
	if state != Paid || reference != "provider-ref-2" || sequence != 7 {
		t.Fatalf("got intent %q/%q/%d, want %q/%q/7", state, reference, sequence, Paid, "provider-ref-2")
	}

	altered := []byte("event-2\nintent-2\n8\npaid\nchanged")
	recorder := requestWithSignature(handlerA, secret, now, altered, Sign(secret, fmt.Sprint(now.Unix()), []byte("event-2\nintent-2\n8\npaid\noriginal")))
	if recorder.Code != http.StatusUnauthorized {
		t.Fatalf("got altered-body status %d, want %d", recorder.Code, http.StatusUnauthorized)
	}

	stale := []byte("event-stale\nintent-2\n6\npaid\nold-ref")
	staleRecorder := signedRequest(t, handlerB, secret, now, stale)
	if staleRecorder.Code != http.StatusNoContent {
		t.Fatalf("got stale-event status %d, want %d", staleRecorder.Code, http.StatusNoContent)
	}
	if err := poolA.QueryRowContext(ctx, `SELECT COUNT(*) FROM payment_webhook_events WHERE event_id = ?`, "event-stale").Scan(&count); err != nil || count != 1 {
		t.Fatalf("got stale event rows %d, err %v; want recorded delivery, nil", count, err)
	}
	if err := poolA.QueryRowContext(ctx, `SELECT provider_ref, last_event_sequence FROM payment_intents WHERE intent_id = ?`, "intent-2").Scan(&reference, &sequence); err != nil {
		t.Fatal(err)
	}
	if reference != "provider-ref-2" || sequence != 7 {
		t.Fatalf("got stale overwrite %q/%d, want %q/7", reference, sequence, "provider-ref-2")
	}

	if _, err := poolA.ExecContext(ctx, `DROP TABLE payment_webhook_events`); err != nil {
		t.Fatal(err)
	}
	failed := []byte("event-3\nintent-2\n9\npaid\nprovider-ref-new")
	failedRecorder := signedRequest(t, handlerB, secret, now, failed)
	if failedRecorder.Code != http.StatusServiceUnavailable {
		t.Fatalf("got failed database status %d, want %d", failedRecorder.Code, http.StatusServiceUnavailable)
	}
	if err := poolA.QueryRowContext(ctx, `SELECT state, provider_ref FROM payment_intents WHERE intent_id = ?`, "intent-2").Scan(&state, &reference); err != nil {
		t.Fatal(err)
	}
	if state != Paid || reference != "provider-ref-2" {
		t.Fatalf("got intent after DB failure %q/%q, want %q/%q", state, reference, Paid, "provider-ref-2")
	}
}

func TestWebhookRejectsInvalidSignatureAndOversizedBody(t *testing.T) {
	ctx := context.Background()
	pool := openPool(t, filepath.Join(t.TempDir(), "payments.db"))
	applySchema(t, ctx, pool)
	service, err := New(pool, NewFakeProvider())
	if err != nil {
		t.Fatal(err)
	}
	now := time.Unix(1_800_000_000, 0)
	handler := service.WebhookHandler([]byte("test secret"), time.Minute, func() time.Time { return now })
	body := []byte("event\nintent\n1\npaid\nref")
	recorder := requestWithSignature(handler, []byte("wrong secret"), now, body, "00")
	if recorder.Code != http.StatusUnauthorized {
		t.Fatalf("got invalid-signature status %d, want %d", recorder.Code, http.StatusUnauthorized)
	}
	request := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(strings.Repeat("x", int(MaxWebhookBody+1))))
	request.Header.Set("X-Webhook-Timestamp", fmt.Sprint(now.Unix()))
	request.Header.Set("X-Webhook-Signature", Sign([]byte("test secret"), fmt.Sprint(now.Unix()), []byte{}))
	recorder = httptest.NewRecorder()
	handler.ServeHTTP(recorder, request)
	if recorder.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("got oversized-body status %d, want %d", recorder.Code, http.StatusRequestEntityTooLarge)
	}
}

func TestWebhookRejectsAmbiguousHeadersAndExtremeTimestamps(t *testing.T) {
	ctx := context.Background()
	pool := openPool(t, filepath.Join(t.TempDir(), "payments.db"))
	applySchema(t, ctx, pool)
	service, err := New(pool, NewFakeProvider())
	if err != nil {
		t.Fatal(err)
	}
	now := time.Unix(1_800_000_000, 0)
	secret := []byte("test-only webhook secret")
	handler := service.WebhookHandler(secret, time.Minute, func() time.Time { return now })
	body := []byte("event\nintent\n1\npaid\nref")
	timestamp := fmt.Sprint(now.Unix())
	signature := Sign(secret, timestamp, body)

	for _, tc := range []struct {
		name   string
		header string
		values []string
	}{
		{name: "duplicate timestamp", header: "X-Webhook-Timestamp", values: []string{timestamp, timestamp}},
		{name: "duplicate signature", header: "X-Webhook-Signature", values: []string{signature, signature}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			request := httptest.NewRequest(http.MethodPost, "/", bytes.NewReader(body))
			request.Header.Set("X-Webhook-Timestamp", timestamp)
			request.Header.Set("X-Webhook-Signature", signature)
			request.Header[tc.header] = tc.values
			recorder := httptest.NewRecorder()
			handler.ServeHTTP(recorder, request)
			if recorder.Code != http.StatusUnauthorized {
				t.Fatalf("got ambiguous-header status %d, want %d", recorder.Code, http.StatusUnauthorized)
			}
		})
	}

	for _, extreme := range []string{"9223372036854775807", "-9223372036854775808"} {
		request := httptest.NewRequest(http.MethodPost, "/", bytes.NewReader(body))
		request.Header.Set("X-Webhook-Timestamp", extreme)
		request.Header.Set("X-Webhook-Signature", Sign(secret, extreme, body))
		recorder := httptest.NewRecorder()
		handler.ServeHTTP(recorder, request)
		if recorder.Code != http.StatusUnauthorized {
			t.Fatalf("got extreme-timestamp status %d, want %d", recorder.Code, http.StatusUnauthorized)
		}
	}
}

func TestWebhookRejectsUnknownIntentConflictingReplayAndPaidReference(t *testing.T) {
	ctx := context.Background()
	pool := openPool(t, filepath.Join(t.TempDir(), "payments.db"))
	applySchema(t, ctx, pool)
	service, err := New(pool, NewFakeProvider())
	if err != nil {
		t.Fatal(err)
	}
	if err := service.CreateIntent(ctx, "intent", "charge-key", 1250); err != nil {
		t.Fatal(err)
	}
	now := time.Unix(1_800_000_000, 0)
	secret := []byte("test-only webhook secret")
	handler := service.WebhookHandler(secret, time.Minute, func() time.Time { return now })
	request := func(body string) *httptest.ResponseRecorder {
		t.Helper()
		return signedRequest(t, handler, secret, now, []byte(body))
	}

	if got := request("unknown-event\nmissing\n1\npaid\nref").Code; got != http.StatusNotFound {
		t.Fatalf("got unknown-intent status %d, want %d", got, http.StatusNotFound)
	}
	if got := request("missing-ref\nintent\n1\npaid\n ").Code; got != http.StatusBadRequest {
		t.Fatalf("got missing-reference status %d, want %d", got, http.StatusBadRequest)
	}

	first := "event\nintent\n2\npaid\nref-2"
	if got := request(first).Code; got != http.StatusNoContent {
		t.Fatalf("got first-event status %d, want %d", got, http.StatusNoContent)
	}
	if got := request(first).Code; got != http.StatusNoContent {
		t.Fatalf("got identical-replay status %d, want %d", got, http.StatusNoContent)
	}
	if got := request("event\nintent\n2\npaid\nother-ref").Code; got != http.StatusConflict {
		t.Fatalf("got conflicting-replay status %d, want %d", got, http.StatusConflict)
	}
	if got := request("same-sequence\nintent\n2\npaid\nother-ref").Code; got != http.StatusConflict {
		t.Fatalf("got same-sequence conflicting-reference status %d, want %d", got, http.StatusConflict)
	}
	if got := request("new-event\nintent\n3\npaid\nother-ref").Code; got != http.StatusConflict {
		t.Fatalf("got incompatible-paid-reference status %d, want %d", got, http.StatusConflict)
	}

	var count int
	if err := pool.QueryRowContext(ctx, `SELECT COUNT(*) FROM payment_webhook_events`).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 1 {
		t.Fatalf("got %d persisted events, want 1", count)
	}
}

func openPool(t *testing.T, path string) *sql.DB {
	t.Helper()
	pool, err := sqlite.Open(context.Background(), path, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	pool.SetMaxOpenConns(1)
	t.Cleanup(func() {
		if err := pool.Close(); err != nil {
			t.Errorf("close pool: %v", err)
		}
	})
	return pool
}

func applySchema(t *testing.T, ctx context.Context, pool *sql.DB) {
	t.Helper()
	for _, statement := range Schema() {
		if _, err := pool.ExecContext(ctx, statement); err != nil {
			t.Fatalf("apply explicit test schema: %v", err)
		}
	}
}

func signedRequest(t *testing.T, handler http.Handler, secret []byte, now time.Time, body []byte) *httptest.ResponseRecorder {
	t.Helper()
	return requestWithSignature(handler, secret, now, body, Sign(secret, fmt.Sprint(now.Unix()), body))
}

func requestWithSignature(handler http.Handler, secret []byte, now time.Time, body []byte, signature string) *httptest.ResponseRecorder {
	request := httptest.NewRequest(http.MethodPost, "/", bytes.NewReader(body))
	request.Header.Set("X-Webhook-Timestamp", fmt.Sprint(now.Unix()))
	request.Header.Set("X-Webhook-Signature", signature)
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, request)
	return recorder
}

func (p *FakeProvider) chargeCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.charges)
}
