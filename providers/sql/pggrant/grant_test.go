package pggrant

import (
	"bufio"
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/monstercameron/GoWebFrameWerks/rpc"
	"github.com/monstercameron/GoWebFrameWire/delivery"
	"github.com/monstercameron/GoWebFrameWire/identity"
	sqlstore "github.com/monstercameron/GoWebFrameWire/providers/sql"
	"github.com/monstercameron/GoWebFrameWire/providers/sql/internal/pgtest"
	"github.com/monstercameron/GoWebFrameWire/providers/sql/postgres"
	wire "github.com/monstercameron/GoWebFrameWire/wire"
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

func TestPostgresRevocationStopsSecondInstanceStream(t *testing.T) {
	dsn := pgtest.DSN(t)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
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
	storeA, err := New(dbA)
	if err != nil {
		t.Fatal(err)
	}
	storeB, err := New(dbB)
	if err != nil {
		t.Fatal(err)
	}
	grant := testGrant(t)
	revision, err := storeA.Provision(ctx, grant, 0)
	if err != nil {
		t.Fatal(err)
	}
	p := principal(grant, revision)
	guard, err := delivery.New(storeB.Revision, func(context.Context, identity.Principal, *rpc.Call) error { return nil }, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	reg := rpc.NewRegistry()
	stream := rpc.Stream[string, string](reg, "revocation.events")
	release := make(chan struct{})
	s, err := wire.New(
		wire.WithRegistry(reg), wire.WithAuthenticator(p.Audience, revocationAuthenticator{principal: p}),
		wire.WithStream(stream, func(_ context.Context, _ string, w *rpc.StreamWriter[string]) error {
			if err := w.Send("visible-before-revocation"); err != nil {
				return err
			}
			<-release
			return w.Send("SYN_PROTECTED_AFTER_REVOCATION")
		}, func(context.Context, identity.Principal) identity.Outcome { return identity.Allow() }),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := s.Shutdown(context.Background()); err != nil {
			t.Error(err)
		}
	})
	h := s.Wrap(s.Binding().HTTPHandler(append(guard.HTTPOptions(), rpc.WithPingInterval(time.Hour))...))
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, srv.URL+"/_fw/rpc/revocation.events", strings.NewReader(`"resource"`))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer fixture")
	resp, err := srv.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("stream status = %d, want 200", resp.StatusCode)
	}
	reader := bufio.NewReader(resp.Body)
	var firstFrame strings.Builder
	for !strings.Contains(firstFrame.String(), "visible-before-revocation") {
		line, err := reader.ReadString('\n')
		if err != nil {
			t.Fatalf("read first stream frame %q: %v", firstFrame.String(), err)
		}
		firstFrame.WriteString(line)
	}
	started := time.Now()
	if _, err := storeA.Revoke(ctx, p, p.Revision); err != nil {
		t.Fatal(err)
	}
	close(release)
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	if elapsed := time.Since(started); elapsed > 5*time.Second {
		t.Fatalf("revoked instance B stream in %v, want <= 5s", elapsed)
	}
	if strings.Contains(string(body), "SYN_PROTECTED_AFTER_REVOCATION") || !strings.Contains(string(body), "stream_denied") {
		t.Fatalf("revoked stream response = %q, want denial without protected frame", body)
	}
}

type revocationAuthenticator struct{ principal identity.Principal }

func (a revocationAuthenticator) Authenticate(context.Context, identity.Credential, string) (identity.Principal, identity.Outcome) {
	return a.principal, identity.Allow()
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
	committedAt := time.Now()
	revokedRevision, err := b.Revoke(ctx, current, 2)
	if err != nil || revokedRevision != 3 {
		t.Fatalf("Revoke() = (%d, %v), want (3, nil)", revokedRevision, err)
	}
	revokedAt := time.Now()
	if got, err := a.Revision(ctx, current); err != nil || got != 0 {
		t.Fatalf("Revision(revoked) = (%d, %v), want (0, nil)", got, err)
	}
	if observed := time.Since(committedAt); observed > 5*time.Second {
		t.Fatalf("second-pool revocation denial took %v, want <= 5s (revoke returned at %v)", observed, revokedAt.Sub(committedAt))
	}
	t.Logf("second-pool denial observed %v after revoke commit; revoke call took %v", time.Since(committedAt), revokedAt.Sub(committedAt))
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
