package pgapproval

import (
	"context"
	"crypto/rand"
	"database/sql"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/monstercameron/GoWebFrameWerks/rpc"
	"github.com/monstercameron/GoWebFrameWire/providers/sql/internal/pgtest"
	"github.com/monstercameron/GoWebFrameWire/providers/sql/postgres"
)

func TestPostgresApprovalLifecycle(t *testing.T) {
	db := postgresDB(t)
	store, err := New(db)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	approval := testApproval()
	input := []byte(`{"body":"reviewed"}`)
	approval.Digest = rpc.ReplayDigest(input)
	if err := store.Prepare(ctx, approval, input); err != nil {
		t.Fatal(err)
	}
	gotApproval, gotInput, err := store.Pending(ctx, approval.ID)
	if err != nil {
		t.Fatal(err)
	}
	if gotApproval.ID != approval.ID || gotApproval.Key != approval.Key ||
		gotApproval.GrantID != approval.GrantID || gotApproval.Revision != approval.Revision ||
		gotApproval.Digest != approval.Digest || !gotApproval.ExpiresAt.Equal(approval.ExpiresAt) {
		t.Fatalf("got approval %+v, want %+v", gotApproval, approval)
	}
	if string(gotInput) != string(input) {
		t.Fatalf("got input %q, want %q", gotInput, input)
	}
	if err := store.Confirm(ctx, approval); err != nil {
		t.Fatal(err)
	}

	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Consume(ctx, tx, approval); err != nil {
		t.Fatal(err)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}

	tx, err = db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Consume(ctx, tx, approval); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	tx = mustBegin(t, db)
	if err := store.Consume(ctx, tx, approval); !errors.Is(err, ErrNotFound) {
		_ = tx.Rollback()
		t.Fatalf("got consume error %v, want %v", err, ErrNotFound)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
}

func TestPostgresApprovalRejectsStaleBindings(t *testing.T) {
	db := postgresDB(t)
	store, err := New(db)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	approval := testApproval()
	if err := store.Prepare(ctx, approval, []byte("review")); err != nil {
		t.Fatal(err)
	}
	if err := store.Confirm(ctx, approval); err != nil {
		t.Fatal(err)
	}

	stale := approval
	stale.GrantID = "revoked-grant"
	tx := mustBegin(t, db)
	if err := store.Consume(ctx, tx, stale); !errors.Is(err, ErrNotFound) {
		_ = tx.Rollback()
		t.Fatalf("got stale grant error %v, want %v", err, ErrNotFound)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	stale = approval
	stale.Revision++
	if err := store.Cancel(ctx, stale); !errors.Is(err, ErrNotFound) {
		t.Fatalf("got stale revision error %v, want %v", err, ErrNotFound)
	}
	tx = mustBegin(t, db)
	if err := store.Consume(ctx, tx, approval); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
}

func TestOperationBindingAndCancellation(t *testing.T) {
	db := postgresDB(t)
	store, err := New(db)
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	a := testApproval()
	if err := store.Prepare(ctx, a, []byte("review")); err != nil {
		t.Fatal(err)
	}
	other := a
	other.ID = rand.Text()
	other.Digest = rpc.ReplayDigest([]byte("changed"))
	if err := store.Prepare(ctx, other, []byte("changed")); err == nil {
		t.Fatal("rebound operation to different input")
	}
	if err := store.Cancel(ctx, a); err != nil {
		t.Fatal(err)
	}
	if err := store.Confirm(ctx, a); !errors.Is(err, ErrNotFound) {
		t.Fatalf("confirm after cancel got %v, want ErrNotFound", err)
	}
	if _, _, err := store.Pending(ctx, a.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("pending after cancel got %v, want ErrNotFound", err)
	}
	expired := testApproval()
	expired.Key.OperationID = "expired"
	expired.ExpiresAt = time.Now().Add(-time.Hour)
	if err := store.Prepare(ctx, expired, []byte("review")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expired preparation got %v, want ErrNotFound", err)
	}
}

func TestPostgresApprovalConcurrentConsumption(t *testing.T) {
	db := postgresDB(t)
	store, err := New(db)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	approval := testApproval()
	if err := store.Prepare(ctx, approval, []byte("review")); err != nil {
		t.Fatal(err)
	}
	if err := store.Confirm(ctx, approval); err != nil {
		t.Fatal(err)
	}

	start := make(chan struct{})
	results := make(chan error, 2)
	var wg sync.WaitGroup
	for range 2 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			tx, err := db.BeginTx(ctx, nil)
			if err != nil {
				results <- err
				return
			}
			<-start
			err = store.Consume(ctx, tx, approval)
			if err != nil {
				_ = tx.Rollback()
				results <- err
				return
			}
			results <- tx.Commit()
		}()
	}
	close(start)
	wg.Wait()
	close(results)
	var success, rejected int
	for err := range results {
		switch {
		case err == nil:
			success++
		case errors.Is(err, ErrNotFound):
			rejected++
		default:
			t.Fatalf("got concurrent consume error %v, want one success and one stale rejection", err)
		}
	}
	if success != 1 || rejected != 1 {
		t.Fatalf("got %d successful and %d rejected consumptions, want 1 each", success, rejected)
	}
}

func postgresDB(t *testing.T) *sql.DB {
	t.Helper()
	db, err := postgres.Open(t.Context(), pgtest.DSN(t))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Errorf("close PostgreSQL database: %v", err)
		}
	})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	if err := db.PingContext(ctx); err != nil {
		t.Fatalf("connect to opt-in PostgreSQL test database: %v", err)
	}
	if _, err := db.ExecContext(ctx, Schema); err != nil {
		t.Fatalf("apply explicit test schema: %v", err)
	}
	return db
}

func testApproval() Approval {
	return Approval{
		ID:        "pgapproval-test-" + rand.Text(),
		Key:       rpc.ReplayKey{Application: "app-a", Tenant: "tenant-a", Issuer: "issuer-a", Subject: "subject-a", Client: "client-a", Delegation: "delegated", Method: "/feed.Post", OperationID: "operation-a"},
		GrantID:   "grant-a",
		Revision:  7,
		Digest:    rpc.ReplayDigest([]byte("review")),
		ExpiresAt: time.Now().Add(5 * time.Minute).UTC().Truncate(time.Microsecond),
	}
}

func TestInvalidBinding(t *testing.T) {
	for _, invalid := range []func(*Approval){
		func(a *Approval) { a.Key.Tenant = "" }, func(a *Approval) { a.Revision = 0 },
		func(a *Approval) { a.Key.Client = "" }, func(a *Approval) { a.Key.Method = "" }, func(a *Approval) { a.Key.Issuer = "" },
	} {
		a := testApproval()
		invalid(&a)
		if validate(a) == nil {
			t.Fatal("accepted incomplete binding")
		}
	}
	for _, input := range [][]byte{nil, []byte("changed"), make([]byte, MaxInputBytes+1)} {
		a := testApproval()
		if len(input) != len("changed") {
			a.Digest = rpc.ReplayDigest(input)
		}
		if err := new(Store).Prepare(t.Context(), a, input); err == nil {
			t.Fatal("accepted invalid input")
		}
	}
}

func mustBegin(t *testing.T, db *sql.DB) *sql.Tx {
	t.Helper()
	tx, err := db.Begin()
	if err != nil {
		t.Fatal("begin transaction:", err)
	}
	return tx
}
