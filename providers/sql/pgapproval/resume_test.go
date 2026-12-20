package pgapproval_test

import (
	"context"
	"crypto/rand"
	"database/sql"
	"errors"
	"testing"
	"time"

	"github.com/monstercameron/GoWebFrameWerks/rpc"
	"github.com/monstercameron/GoWebFrameWire/providers/sql/internal/pgtest"
	"github.com/monstercameron/GoWebFrameWire/providers/sql/pgapproval"
	"github.com/monstercameron/GoWebFrameWire/providers/sql/postgres"
)

func TestResumeAcrossPools(t *testing.T) {
	dsn := pgtest.DSN(t)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	pools := make([]*sql.DB, 2)
	stores := make([]*pgapproval.Store, 2)
	for i := range pools {
		pool, err := postgres.Open(ctx, dsn)
		if err != nil {
			t.Fatalf("open pool %d: %v", i, err)
		}
		pools[i] = pool
		t.Cleanup(func() {
			if err := pool.Close(); err != nil {
				t.Errorf("close pool %d: %v", i, err)
			}
		})
		stores[i], err = pgapproval.New(pool)
		if err != nil {
			t.Fatalf("create store %d: %v", i, err)
		}
	}
	if _, err := pools[0].ExecContext(ctx, pgapproval.Schema); err != nil {
		t.Fatalf("apply approval schema: %v", err)
	}

	input := []byte(`{"body":"reviewed"}`)
	approval := resumeTestApproval(input)
	if err := stores[0].Prepare(ctx, approval, input); err != nil {
		t.Fatal("prepare approval:", err)
	}
	if _, err := stores[1].Resume(ctx, approval.ID, approval.Key, approval.GrantID, approval.Revision, input); !errors.Is(err, pgapproval.ErrNotFound) {
		t.Fatalf("resume pending approval = %v, want ErrNotFound", err)
	}
	if err := stores[0].Confirm(ctx, approval); err != nil {
		t.Fatal("confirm approval:", err)
	}

	got, err := stores[1].Resume(ctx, approval.ID, approval.Key, approval.GrantID, approval.Revision, input)
	if err != nil {
		t.Fatal("resume approved binding on second pool:", err)
	}
	assertResumeApproval(t, got, approval)

	tx, err := pools[1].BeginTx(ctx, nil)
	if err != nil {
		t.Fatal("begin consume transaction:", err)
	}
	if err := stores[1].Consume(ctx, tx, approval); err != nil {
		_ = tx.Rollback()
		t.Fatal("consume approval:", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal("commit consume transaction:", err)
	}

	got, err = stores[0].Resume(ctx, approval.ID, approval.Key, approval.GrantID, approval.Revision, input)
	if err != nil {
		t.Fatal("resume consumed binding for replay on first pool:", err)
	}
	assertResumeApproval(t, got, approval)
}

func TestResumeRejectsAlteredBindingsAndInput(t *testing.T) {
	dsn := pgtest.DSN(t)
	db, err := postgres.Open(t.Context(), dsn)
	if err != nil {
		t.Fatal("open PostgreSQL pool:", err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Errorf("close pool: %v", err)
		}
	})
	if _, err := db.ExecContext(t.Context(), pgapproval.Schema); err != nil {
		t.Fatal("apply approval schema:", err)
	}
	store, err := pgapproval.New(db)
	if err != nil {
		t.Fatal(err)
	}

	input := []byte(`{"body":"reviewed"}`)
	approval := resumeTestApproval(input)
	if err := store.Prepare(t.Context(), approval, input); err != nil {
		t.Fatal("prepare approval:", err)
	}
	if err := store.Confirm(t.Context(), approval); err != nil {
		t.Fatal("confirm approval:", err)
	}

	tests := []struct {
		name     string
		id       string
		key      rpc.ReplayKey
		grantID  string
		revision uint64
		input    []byte
	}{
		{name: "id", id: approval.ID + "-other", key: approval.Key, grantID: approval.GrantID, revision: approval.Revision, input: input},
		{name: "application", id: approval.ID, key: changedReplayKey(approval.Key, func(k *rpc.ReplayKey) { k.Application += "-other" }), grantID: approval.GrantID, revision: approval.Revision, input: input},
		{name: "tenant", id: approval.ID, key: changedReplayKey(approval.Key, func(k *rpc.ReplayKey) { k.Tenant += "-other" }), grantID: approval.GrantID, revision: approval.Revision, input: input},
		{name: "issuer", id: approval.ID, key: changedReplayKey(approval.Key, func(k *rpc.ReplayKey) { k.Issuer += "-other" }), grantID: approval.GrantID, revision: approval.Revision, input: input},
		{name: "subject", id: approval.ID, key: changedReplayKey(approval.Key, func(k *rpc.ReplayKey) { k.Subject += "-other" }), grantID: approval.GrantID, revision: approval.Revision, input: input},
		{name: "client", id: approval.ID, key: changedReplayKey(approval.Key, func(k *rpc.ReplayKey) { k.Client += "-other" }), grantID: approval.GrantID, revision: approval.Revision, input: input},
		{name: "delegation", id: approval.ID, key: changedReplayKey(approval.Key, func(k *rpc.ReplayKey) { k.Delegation += "-other" }), grantID: approval.GrantID, revision: approval.Revision, input: input},
		{name: "method", id: approval.ID, key: changedReplayKey(approval.Key, func(k *rpc.ReplayKey) { k.Method += "-other" }), grantID: approval.GrantID, revision: approval.Revision, input: input},
		{name: "operation id", id: approval.ID, key: changedReplayKey(approval.Key, func(k *rpc.ReplayKey) { k.OperationID += "-other" }), grantID: approval.GrantID, revision: approval.Revision, input: input},
		{name: "grant", id: approval.ID, key: approval.Key, grantID: approval.GrantID + "-other", revision: approval.Revision, input: input},
		{name: "revision", id: approval.ID, key: approval.Key, grantID: approval.GrantID, revision: approval.Revision + 1, input: input},
		{name: "altered input", id: approval.ID, key: approval.Key, grantID: approval.GrantID, revision: approval.Revision, input: []byte(`{"body":"changed"}`)},
		{name: "oversized input", id: approval.ID, key: approval.Key, grantID: approval.GrantID, revision: approval.Revision, input: make([]byte, pgapproval.MaxInputBytes+1)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := store.Resume(t.Context(), tt.id, tt.key, tt.grantID, tt.revision, tt.input); !errors.Is(err, pgapproval.ErrNotFound) {
				t.Fatalf("resume altered binding = %v, want ErrNotFound", err)
			}
		})
	}
}

func TestResumeUsesDatabaseExpiryAndRejectsUnsafeStates(t *testing.T) {
	dsn := pgtest.DSN(t)
	db, err := postgres.Open(t.Context(), dsn)
	if err != nil {
		t.Fatal("open PostgreSQL pool:", err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Errorf("close pool: %v", err)
		}
	})
	if _, err := db.ExecContext(t.Context(), pgapproval.Schema); err != nil {
		t.Fatal("apply approval schema:", err)
	}
	store, err := pgapproval.New(db)
	if err != nil {
		t.Fatal(err)
	}
	input := []byte("reviewed")

	for _, state := range []string{"cancelled", "expired"} {
		t.Run(state, func(t *testing.T) {
			approval := resumeTestApproval(input)
			if err := store.Prepare(t.Context(), approval, input); err != nil {
				t.Fatal("prepare approval:", err)
			}
			if state == "cancelled" {
				if err := store.Cancel(t.Context(), approval); err != nil {
					t.Fatal("cancel approval:", err)
				}
			} else {
				if err := store.Confirm(t.Context(), approval); err != nil {
					t.Fatal("confirm approval:", err)
				}
				if _, err := db.ExecContext(t.Context(), `UPDATE wire_approvals SET expires_at = clock_timestamp() - interval '1 second' WHERE id = $1`, approval.ID); err != nil {
					t.Fatal("expire approval using database clock:", err)
				}
			}
			if _, err := store.Resume(t.Context(), approval.ID, approval.Key, approval.GrantID, approval.Revision, input); !errors.Is(err, pgapproval.ErrNotFound) {
				t.Fatalf("resume %s approval = %v, want ErrNotFound", state, err)
			}
		})
	}
}

func resumeTestApproval(input []byte) pgapproval.Approval {
	return pgapproval.Approval{
		ID: "resume-" + rand.Text(),
		Key: rpc.ReplayKey{
			Application: "app-a", Tenant: "tenant-a", Issuer: "issuer-a",
			Subject: "subject-a", Client: "client-a", Delegation: "delegated",
			Method: "/feed.Post", OperationID: "operation-" + rand.Text(),
		},
		GrantID: "grant-a", Revision: 7, Digest: rpc.ReplayDigest(input),
		ExpiresAt: time.Now().Add(5 * time.Minute).UTC().Truncate(time.Microsecond),
	}
}

func assertResumeApproval(t *testing.T, got, want pgapproval.Approval) {
	t.Helper()
	if got.ID != want.ID || got.Key != want.Key || got.GrantID != want.GrantID ||
		got.Revision != want.Revision || got.Digest != want.Digest || !got.ExpiresAt.Equal(want.ExpiresAt) {
		t.Fatalf("resumed approval = %+v, want %+v", got, want)
	}
}

func changedReplayKey(key rpc.ReplayKey, change func(*rpc.ReplayKey)) rpc.ReplayKey {
	change(&key)
	return key
}
