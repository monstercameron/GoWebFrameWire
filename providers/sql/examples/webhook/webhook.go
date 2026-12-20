// Package webhook demonstrates durable external effects and signed callback
// intake using application-owned SQL and a fake provider.
package webhook

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/monstercameron/GoWebFrameWerks/db"
	"github.com/monstercameron/GoWebFrameWire/providers/sql/pgjob"
)

const (
	// Pending is an intent that has not yet been authoritatively completed.
	Pending = "pending"
	// Paid is the terminal successful state in this deliberately small example.
	Paid = "paid"
	// MaxWebhookBody is the maximum accepted raw callback body size.
	MaxWebhookBody int64 = 4096
)

var (
	errUnknownIntent    = errors.New("webhook: unknown intent")
	errConflictingEvent = errors.New("webhook: conflicting event")
)

// Schema returns the SQLite DDL for the example. Apply it explicitly during
// deployment or test setup; New and Handler never create or modify schema.
func Schema() []string {
	return []string{
		`CREATE TABLE payment_intents (
			intent_id TEXT PRIMARY KEY,
			idempotency_key TEXT NOT NULL UNIQUE,
			amount INTEGER NOT NULL CHECK (amount > 0),
			dispatched INTEGER NOT NULL DEFAULT 0 CHECK (dispatched IN (0, 1)),
			state TEXT NOT NULL CHECK (state IN ('pending', 'paid')),
			provider_ref TEXT NOT NULL DEFAULT '',
			last_event_sequence INTEGER NOT NULL DEFAULT 0
		)`,
		`CREATE TABLE payment_webhook_events (
			event_id TEXT PRIMARY KEY,
			intent_id TEXT NOT NULL REFERENCES payment_intents(intent_id),
			sequence INTEGER NOT NULL,
			state TEXT NOT NULL CHECK (state IN ('paid')),
			reference TEXT NOT NULL CHECK (reference <> '')
		)`,
	}
}

// Provider is the narrow external-effect boundary used by the example.
// Implementations must deduplicate Charge calls by the supplied stable key.
type Provider interface {
	Charge(ctx context.Context, key, intentID string, amount int64) (reference string, err error)
	Lookup(ctx context.Context, key string) (reference string, found bool, err error)
}

// Service owns no pool resources; the caller owns pool lifetime and schema
// application. Its methods are safe for concurrent use.
type Service struct {
	pool     *sql.DB
	provider Provider
}

// New returns a service over the caller-owned pool. It does not apply schema.
func New(pool *sql.DB, provider Provider) (*Service, error) {
	if pool == nil || provider == nil {
		return nil, errors.New("webhook: pool and provider are required")
	}
	return &Service{pool: pool, provider: provider}, nil
}

// CreateIntent transactionally records the pending intent and its stable
// downstream idempotency key before any provider call is made.
func (s *Service) CreateIntent(ctx context.Context, intentID, key string, amount int64) error {
	if strings.TrimSpace(intentID) == "" || strings.TrimSpace(key) == "" || amount <= 0 {
		return errors.New("webhook: invalid intent")
	}
	return db.InTx(ctx, s.pool, nil, func(ctx context.Context, tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, `INSERT INTO payment_intents
			(intent_id, idempotency_key, amount, state) VALUES (?, ?, ?, 'pending')`, intentID, key, amount)
		return err
	})
}

// Attempt allows one dispatch across replicas. The provider advertises no
// guaranteed deduplication lifetime. Once dispatched, even a crash before
// sending requires lookup, a signed callback or manual reconciliation.
func (s *Service) Attempt(ctx context.Context, intentID string) error {
	var key string
	var amount int64
	err := s.pool.QueryRowContext(ctx, `UPDATE payment_intents SET dispatched = 1
		WHERE intent_id = ? AND state = 'pending' AND dispatched = 0
		RETURNING idempotency_key, amount`, intentID).Scan(&key, &amount)
	if errors.Is(err, sql.ErrNoRows) {
		var state string
		if err := s.pool.QueryRowContext(ctx, `SELECT state FROM payment_intents WHERE intent_id = ?`, intentID).Scan(&state); err != nil {
			return fmt.Errorf("webhook: read intent: %w", err)
		}
		if state == Paid {
			return nil
		}
		return pgjob.Stop(errors.New("webhook: reconcile previous dispatch"))
	}
	if err != nil {
		return fmt.Errorf("webhook: reserve dispatch: %w", err)
	}
	reference, err := s.provider.Charge(ctx, key, intentID, amount)
	if err != nil {
		return pgjob.Stop(fmt.Errorf("webhook: provider outcome may be unknown: %w", err))
	}
	if strings.TrimSpace(reference) == "" {
		return pgjob.Stop(errors.New("webhook: provider returned an empty reference"))
	}
	if err := s.markPaid(ctx, intentID, key, reference); err != nil {
		return pgjob.Stop(err)
	}
	return nil
}

// Reconcile looks up an uncertain effect by its persisted key. It does not
// issue another charge and leaves unresolved outcomes pending for manual or
// later reconciliation.
func (s *Service) Reconcile(ctx context.Context, intentID string) (bool, error) {
	var key, state string
	if err := s.pool.QueryRowContext(ctx, `SELECT idempotency_key, state
		FROM payment_intents WHERE intent_id = ?`, intentID).Scan(&key, &state); err != nil {
		return false, fmt.Errorf("webhook: read intent: %w", err)
	}
	if state == Paid {
		return true, nil
	}
	reference, found, err := s.provider.Lookup(ctx, key)
	if err != nil || !found {
		return false, err
	}
	if strings.TrimSpace(reference) == "" {
		return false, errors.New("webhook: provider returned an empty reference")
	}
	if err := s.markPaid(ctx, intentID, key, reference); err != nil {
		return false, err
	}
	return true, nil
}

// WebhookHandler returns a raw-body HMAC-SHA256 callback handler. It checks a
// bounded timestamp and signature before parsing, then commits event
// deduplication and the authoritative transition in one transaction. The
// handler acknowledges only after that transaction commits.
func (s *Service) WebhookHandler(secret []byte, maxAge time.Duration, now func() time.Time) http.Handler {
	if now == nil {
		now = time.Now
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || maxAge <= 0 || len(secret) == 0 {
			http.Error(w, "invalid webhook configuration or method", http.StatusBadRequest)
			return
		}
		r.Body = http.MaxBytesReader(w, r.Body, MaxWebhookBody)
		body, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, "invalid webhook body", http.StatusRequestEntityTooLarge)
			return
		}
		timestamps := r.Header.Values("X-Webhook-Timestamp")
		if len(timestamps) != 1 {
			http.Error(w, "invalid webhook timestamp", http.StatusUnauthorized)
			return
		}
		timestamp, err := strconv.ParseInt(timestamps[0], 10, 64)
		if err != nil || now().Sub(time.Unix(timestamp, 0)).Abs() > maxAge {
			http.Error(w, "invalid webhook timestamp", http.StatusUnauthorized)
			return
		}
		signatures := r.Header.Values("X-Webhook-Signature")
		if len(signatures) != 1 {
			http.Error(w, "invalid webhook signature", http.StatusUnauthorized)
			return
		}
		signature, err := hex.DecodeString(signatures[0])
		if err != nil {
			http.Error(w, "invalid webhook signature", http.StatusUnauthorized)
			return
		}
		mac := hmac.New(sha256.New, secret)
		_, _ = mac.Write(append([]byte(timestamps[0]+"."), body...))
		if !hmac.Equal(signature, mac.Sum(nil)) {
			http.Error(w, "invalid webhook signature", http.StatusUnauthorized)
			return
		}
		var event callback
		if err := decodeCallback(body, &event); err != nil {
			http.Error(w, "invalid webhook event", http.StatusBadRequest)
			return
		}
		if err := s.applyCallback(r.Context(), event); err != nil {
			if errors.Is(err, errUnknownIntent) {
				http.Error(w, "unknown webhook intent", http.StatusNotFound)
				return
			}
			if errors.Is(err, errConflictingEvent) {
				http.Error(w, "conflicting webhook event", http.StatusConflict)
				return
			}
			http.Error(w, "webhook persistence failed", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
}

type callback struct {
	EventID   string
	IntentID  string
	Sequence  int64
	State     string
	Reference string
}

func decodeCallback(raw []byte, event *callback) error {
	parts := strings.Split(string(raw), "\n")
	if len(parts) != 5 || strings.TrimSpace(parts[0]) == "" || strings.TrimSpace(parts[1]) == "" || parts[3] != Paid || strings.TrimSpace(parts[4]) == "" {
		return errors.New("invalid event fields")
	}
	sequence, err := strconv.ParseInt(parts[2], 10, 64)
	if err != nil || sequence <= 0 {
		return errors.New("invalid event sequence")
	}
	*event = callback{EventID: parts[0], IntentID: parts[1], Sequence: sequence, State: parts[3], Reference: parts[4]}
	return nil
}

func (s *Service) applyCallback(ctx context.Context, event callback) error {
	var exists int
	if err := s.pool.QueryRowContext(ctx, `SELECT 1 FROM payment_intents WHERE intent_id = ?`, event.IntentID).Scan(&exists); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return errUnknownIntent
		}
		return err
	}
	return db.InTx(ctx, s.pool, nil, func(ctx context.Context, tx *sql.Tx) error {
		result, err := tx.ExecContext(ctx, `INSERT INTO payment_webhook_events
			(event_id, intent_id, sequence, state, reference) VALUES (?, ?, ?, ?, ?) ON CONFLICT(event_id) DO NOTHING`,
			event.EventID, event.IntentID, event.Sequence, event.State, event.Reference)
		if err != nil {
			return err
		}
		inserted, err := result.RowsAffected()
		if err != nil {
			return err
		}
		if inserted == 0 {
			var storedIntent, storedState, storedReference string
			var storedSequence int64
			if err := tx.QueryRowContext(ctx, `SELECT intent_id, sequence, state, reference
				FROM payment_webhook_events WHERE event_id = ?`, event.EventID).Scan(
				&storedIntent, &storedSequence, &storedState, &storedReference); err != nil {
				return err
			}
			if storedIntent != event.IntentID || storedSequence != event.Sequence ||
				storedState != event.State || storedReference != event.Reference {
				return errConflictingEvent
			}
			return nil
		}
		var state, reference string
		var lastSequence int64
		if err := tx.QueryRowContext(ctx, `SELECT state, provider_ref, last_event_sequence
			FROM payment_intents WHERE intent_id = ?`, event.IntentID).Scan(&state, &reference, &lastSequence); err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				return errUnknownIntent
			}
			return err
		}
		if state == Paid && event.Sequence >= lastSequence && reference != event.Reference {
			return errConflictingEvent
		}
		if state == Paid || event.Sequence <= lastSequence {
			return nil
		}
		_, err = tx.ExecContext(ctx, `UPDATE payment_intents SET state = 'paid', provider_ref = ?,
			last_event_sequence = ? WHERE intent_id = ? AND state = 'pending' AND last_event_sequence < ?`,
			event.Reference, event.Sequence, event.IntentID, event.Sequence)
		return err
	})
}

func (s *Service) markPaid(ctx context.Context, intentID, key, reference string) error {
	if strings.TrimSpace(reference) == "" {
		return errConflictingEvent
	}
	result, err := s.pool.ExecContext(ctx, `UPDATE payment_intents SET state = 'paid', provider_ref = ?
		WHERE intent_id = ? AND idempotency_key = ? AND state = 'pending'`, reference, intentID, key)
	if err != nil {
		return fmt.Errorf("webhook: persist provider result: %w", err)
	}
	n, err := result.RowsAffected()
	if err != nil || n == 1 {
		return err
	}
	// A webhook may have won the race. Treat only the same effect as success.
	var existing string
	err = s.pool.QueryRowContext(ctx, `SELECT provider_ref FROM payment_intents
		WHERE intent_id=? AND idempotency_key=? AND state='paid'`, intentID, key).Scan(&existing)
	if err != nil {
		return err
	}
	if existing != reference {
		return errConflictingEvent
	}
	return nil
}

// Sign returns the example wire signature for a timestamp and exact body.
func Sign(secret []byte, timestamp string, body []byte) string {
	mac := hmac.New(sha256.New, secret)
	_, _ = mac.Write(append([]byte(timestamp+"."), body...))
	return hex.EncodeToString(mac.Sum(nil))
}

// FakeProvider simulates a provider with stable-key deduplication and lookup.
// It performs no network access and stores no real payment data.
type FakeProvider struct {
	mu       sync.Mutex
	charges  map[string]string
	loseNext bool
}

// NewFakeProvider returns an empty in-memory provider fixture.
func NewFakeProvider() *FakeProvider { return &FakeProvider{charges: make(map[string]string)} }

// LoseNextResponse makes the next newly recorded charge return an uncertain
// error after the fake provider has recorded its effect.
func (p *FakeProvider) LoseNextResponse() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.loseNext = true
}

// Charge records at most one result per stable key and can simulate a lost reply.
func (p *FakeProvider) Charge(ctx context.Context, key, intentID string, amount int64) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if reference, ok := p.charges[key]; ok {
		return reference, nil
	}
	reference := "fake-" + intentID
	p.charges[key] = reference
	if p.loseNext {
		p.loseNext = false
		return "", errors.New("simulated lost provider response")
	}
	return reference, nil
}

// Lookup reconciles a recorded fake effect by its stable key.
func (p *FakeProvider) Lookup(ctx context.Context, key string) (string, bool, error) {
	if err := ctx.Err(); err != nil {
		return "", false, err
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	reference, ok := p.charges[key]
	return reference, ok, nil
}
