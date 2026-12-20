package pggrant

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/monstercameron/GoWebFrameWire/identity"
	sqlstore "github.com/monstercameron/GoWebFrameWire/providers/sql"
	"github.com/monstercameron/GoWebFrameWire/providers/sql/internal/pgtest"
	"github.com/monstercameron/GoWebFrameWire/providers/sql/postgres"
)

type revisionFunc func(context.Context, identity.Principal) (uint64, error)

func revisionCallback(s *Store) revisionFunc { return s.Revision }

func TestNewValidation(t *testing.T) {
	var nilPool *sql.DB
	if _, err := New(nilPool); err == nil {
		t.Fatal("New(nil pool) error = nil, want error")
	}
	if _, err := New(new(sql.DB)); err != nil {
		t.Fatalf("New(pool) error = %v, want nil", err)
	}
	if err := validateGrant(testGrant(t)); err != nil {
		t.Fatalf("validateGrant(valid) error = %v, want nil", err)
	}
	invalid := testGrant(t)
	invalid.ClientID = " "
	if err := validateGrant(invalid); err == nil {
		t.Fatal("validateGrant(blank binding) error = nil, want error")
	}
	invalid = testGrant(t)
	invalid.ExpiresAt = time.Now().Add(-time.Second)
	if err := validateGrant(invalid); err == nil {
		t.Fatal("validateGrant(expired grant) error = nil, want error")
	}
}

func TestPostgresGrantTwoPoolsFreshReadCASAndRevocation(t *testing.T) {
	dsn := pgtest.DSN(t)
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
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
	if _, err := dbA.ExecContext(ctx, Schema); err != nil {
		t.Fatalf("apply grant schema: %v", err)
	}

	grant := testGrant(t)
	a, err := New(dbA)
	if err != nil {
		t.Fatal(err)
	}
	b, err := New(dbB)
	if err != nil {
		t.Fatal(err)
	}
	revision, err := a.Provision(ctx, grant, 0)
	if err != nil || revision != 1 {
		t.Fatalf("Provision(initial) = (%d, %v), want (1, nil)", revision, err)
	}
	old := principal(grant, revision)
	if got, err := b.Revision(ctx, old); err != nil || got != revision {
		t.Fatalf("Revision on second pool = (%d, %v), want (%d, nil)", got, err, revision)
	}

	// Both writers use the same expected revision. Exactly one CAS succeeds.
	grantA := grant
	grantA.GrantID = "grant-a"
	grantB := grant
	grantB.GrantID = "grant-b"
	start := make(chan struct{})
	var wg sync.WaitGroup
	var mu sync.Mutex
	updated := make([]uint64, 0, 2)
	activeGrantID := ""
	conflicts := 0
	var writeErr error
	for i, candidate := range []Grant{grantA, grantB} {
		wg.Add(1)
		go func(i int, candidate Grant) {
			defer wg.Done()
			<-start
			provider := a
			if i == 1 {
				provider = b
			}
			got, err := provider.Provision(ctx, candidate, 1)
			mu.Lock()
			defer mu.Unlock()
			if errors.Is(err, ErrConflict) {
				conflicts++
			} else if err != nil {
				writeErr = err
			} else {
				updated = append(updated, got)
				activeGrantID = candidate.GrantID
			}
		}(i, candidate)
	}
	close(start)
	wg.Wait()
	if writeErr != nil || len(updated) != 1 || conflicts != 1 || updated[0] != 2 {
		t.Fatalf("competing Provision results = (revisions %v, conflicts %d, error %v), want ([2], 1, nil)", updated, conflicts, writeErr)
	}

	// No notification is sent. A fresh lookup on pool B observes the swap.
	if got, err := b.Revision(ctx, old); err != nil || got != 0 {
		t.Fatalf("Revision(old grant after missed wake-up) = (%d, %v), want (0, nil)", got, err)
	}
	active := grant
	active.GrantID = activeGrantID
	if got, err := a.Revision(ctx, principal(active, 2)); err != nil || got != 2 {
		t.Fatalf("Revision(current grant) = (%d, %v), want (2, nil)", got, err)
	}
	current := principal(active, 2)
	tx, err := dbA.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback() // Release the grant even when a check fails.
	if err := Lock(ctx, tx, current); err != nil {
		t.Fatal(err)
	}
	// NOWAIT proves the row is pinned without racing a timer.
	if _, err := dbB.ExecContext(ctx, `SELECT revision FROM wire_grants WHERE tenant=$1 FOR UPDATE NOWAIT`, current.Tenant); !errors.Is(postgres.Classify(err), sqlstore.ErrBusy) {
		t.Fatalf("exclusive lock during authorized operation got %v, want busy", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	revokedRevision, err := b.Revoke(ctx, current, 2)
	if err != nil || revokedRevision != 3 {
		t.Fatalf("Revoke() = (%d, %v), want (3, nil)", revokedRevision, err)
	}
	if got, err := a.Revision(ctx, current); err != nil || got != 0 {
		t.Fatalf("Revision(revoked) = (%d, %v), want (0, nil)", got, err)
	}
	if _, err := a.Revoke(ctx, current, 2); !errors.Is(err, ErrConflict) {
		t.Fatalf("Revoke(stale) error = %v, want ErrConflict", err)
	}
	active.GrantID = "grant-after-revoke"
	if revision, err := a.Provision(ctx, active, 3); err != nil || revision != 4 {
		t.Fatalf("Provision(after revoke) = (%d, %v), want (4, nil)", revision, err)
	}
	if _, err := dbA.ExecContext(ctx, `UPDATE wire_grants SET expires_at = clock_timestamp() - interval '1 second' WHERE tenant = $1`, grant.Tenant); err != nil {
		t.Fatalf("expire test grant: %v", err)
	}
	if got, err := b.Revision(ctx, principal(active, 4)); err != nil || got != 0 {
		t.Fatalf("Revision(expired) = (%d, %v), want (0, nil)", got, err)
	}
}

func testGrant(t *testing.T) Grant {
	t.Helper()
	return Grant{
		Tenant: "tenant-" + randomSuffix(t), Subject: "subject", Issuer: "issuer",
		Audience: "audience", ClientID: "client", GrantID: "grant-initial",
		ExpiresAt: time.Now().Add(time.Hour),
	}
}

func principal(grant Grant, revision uint64) identity.Principal {
	return identity.Principal{
		Tenant: grant.Tenant, Subject: grant.Subject, Issuer: grant.Issuer,
		Audience: grant.Audience, ClientID: grant.ClientID, GrantID: grant.GrantID,
		Revision: revision, ExpiresAt: grant.ExpiresAt,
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
