package feedcommit

import (
	"bytes"
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"sync"
	"testing"
	"time"

	"github.com/monstercameron/GoWebFrameWerks/rpc"
	"github.com/monstercameron/GoWebFrameWire/identity"
	"github.com/monstercameron/GoWebFrameWire/providers/sql/internal/pgtest"
	"github.com/monstercameron/GoWebFrameWire/providers/sql/pgapproval"
	"github.com/monstercameron/GoWebFrameWire/providers/sql/pgevent"
	"github.com/monstercameron/GoWebFrameWire/providers/sql/pggrant"
	"github.com/monstercameron/GoWebFrameWire/providers/sql/pgjob"
	"github.com/monstercameron/GoWebFrameWire/providers/sql/pgreplay"
	"github.com/monstercameron/GoWebFrameWire/providers/sql/postgres"
)

func TestCommitAcrossTwoPools(t *testing.T) {
	dsn := pgtest.DSN(t)
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()

	poolA := openPool(t, ctx, dsn)
	poolB := openPool(t, ctx, dsn)
	poolA.SetMaxOpenConns(4)
	poolB.SetMaxOpenConns(4)
	for _, statement := range []string{
		pggrant.Schema, pgapproval.Schema, pgreplay.Schema,
		pgevent.HeadSchema, pgevent.EventSchema, pgjob.Schema, pgjob.DueIndex,
		`CREATE TABLE feed_posts (
			tenant text NOT NULL, feed_id text NOT NULL, post_id text NOT NULL, body bytea NOT NULL, PRIMARY KEY (tenant, post_id)
		)`,
	} {
		if _, err := poolA.ExecContext(ctx, statement); err != nil {
			t.Fatalf("apply example schema: %v", err)
		}
	}
	serviceA, err := New(poolA)
	if err != nil {
		t.Fatal(err)
	}
	serviceB, err := New(poolB)
	if err != nil {
		t.Fatal(err)
	}
	grants, err := pggrant.New(poolA)
	if err != nil {
		t.Fatal(err)
	}
	approvals, err := pgapproval.New(poolA)
	if err != nil {
		t.Fatal(err)
	}

	t.Run("wrong target and reduced scopes cannot use approval", func(t *testing.T) {
		p, a, post := prepare(t, ctx, grants, approvals)
		changed := post
		changed.FeedID = "other"
		if _, err := serviceA.Commit(ctx, p, a, changed); err == nil {
			t.Fatal("changed feed was approved")
		}
		changed.FeedID = "other/tenant"
		if validID(changed.FeedID) {
			t.Fatal("ambiguous feed ID accepted")
		}
		limited := p
		limited.Scopes = nil
		if _, err := serviceA.Commit(ctx, limited, a, post); err == nil {
			t.Fatal("missing write scope accepted")
		}
		if _, err := serviceA.Commit(ctx, p, a, post); err != nil {
			t.Fatal(err)
		}
		if _, err := serviceB.Commit(ctx, limited, a, post); err == nil {
			t.Fatal("missing write scope accepted on replay")
		}
		assertOnce(t, ctx, poolA, a.Key.OperationID)
	})

	t.Run("rollback restores approval and leaves no partial state", func(t *testing.T) {
		principal, approval, post := prepare(t, ctx, grants, approvals)
		// Force a database error after the transaction has consumed the approval.
		if _, err := poolA.ExecContext(ctx, `CREATE FUNCTION fail_feed_post() RETURNS trigger LANGUAGE plpgsql AS $$
			BEGIN RAISE EXCEPTION 'requested rollback'; END $$`); err != nil {
			t.Fatal(err)
		}
		if _, err := poolA.ExecContext(ctx, `CREATE TRIGGER fail_feed_post BEFORE INSERT ON feed_posts
			FOR EACH ROW EXECUTE FUNCTION fail_feed_post()`); err != nil {
			t.Fatal(err)
		}
		if _, err := serviceA.Commit(ctx, principal, approval, post); err == nil {
			t.Fatal("commit with failing post trigger succeeded")
		}
		if _, err := poolA.ExecContext(ctx, `DROP TRIGGER fail_feed_post ON feed_posts`); err != nil {
			t.Fatal(err)
		}
		if _, err := poolA.ExecContext(ctx, `DROP FUNCTION fail_feed_post()`); err != nil {
			t.Fatal(err)
		}
		if got := countFor(t, ctx, poolA, approval.Key.OperationID); got != [3]int{} {
			t.Fatalf("post/event/job counts after rollback = %v, want [0 0 0]", got)
		}
		result, err := serviceB.Commit(ctx, principal, approval, post)
		if err != nil || result.Replayed {
			t.Fatalf("commit after rollback = (%+v, %v), want fresh success", result, err)
		}
		assertOnce(t, ctx, poolB, approval.Key.OperationID)
	})

	t.Run("concurrent resumes through independent pools", func(t *testing.T) {
		principal, approval, post := prepare(t, ctx, grants, approvals)
		start := make(chan struct{})
		results := make(chan commitResult, 2)
		var wg sync.WaitGroup
		for _, service := range []*Service{serviceA, serviceB} {
			wg.Add(1)
			go func(service *Service) {
				defer wg.Done()
				<-start
				result, err := service.Commit(ctx, principal, approval, post)
				results <- commitResult{result: result, err: err}
			}(service)
		}
		close(start)
		wg.Wait()
		close(results)
		fresh, replayed := 0, 0
		for result := range results {
			if result.err != nil {
				t.Fatalf("concurrent commit: %v", result.err)
			}
			if result.result.Replayed {
				replayed++
			} else {
				fresh++
			}
		}
		if fresh != 1 || replayed != 1 {
			t.Fatalf("concurrent outcomes = (%d fresh, %d replayed), want (1, 1)", fresh, replayed)
		}
		assertOnce(t, ctx, poolA, approval.Key.OperationID)
	})

	t.Run("lost acknowledgement returns safe public replay", func(t *testing.T) {
		principal, approval, post := prepare(t, ctx, grants, approvals)
		if _, err := serviceA.Commit(ctx, principal, approval, post); err != nil {
			t.Fatalf("first commit: %v", err)
		}
		got, err := serviceB.Commit(ctx, principal, approval, post)
		if err != nil || !got.Replayed || !bytes.Equal(got.PublicBytes, []byte(publicReceipt)) {
			t.Fatalf("retry after lost acknowledgement = (%+v, %v), want safe replay", got, err)
		}
		for _, private := range [][]byte{post.Body, []byte(approval.ID), []byte(principal.Tenant), []byte(principal.GrantID)} {
			if bytes.Contains(got.PublicBytes, private) {
				t.Fatalf("public replay exposed private bytes %q", private)
			}
		}
		assertOnce(t, ctx, poolB, approval.Key.OperationID)
		if _, err := grants.Revoke(ctx, principal, principal.Revision); err != nil {
			t.Fatalf("revoke grant: %v", err)
		}
		if _, err := serviceB.Commit(ctx, principal, approval, post); err == nil {
			t.Fatal("replayed result after grant revocation")
		}
		assertOnce(t, ctx, poolB, approval.Key.OperationID)
	})
}

type commitResult struct {
	result Result
	err    error
}

func openPool(t *testing.T, ctx context.Context, dsn string) *sql.DB {
	t.Helper()
	db, err := postgres.Open(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Errorf("close PostgreSQL pool: %v", err)
		}
	})
	return db
}

func prepare(t *testing.T, ctx context.Context, grants *pggrant.Store, approvals *pgapproval.Store) (identity.Principal, pgapproval.Approval, Post) {
	t.Helper()
	suffix := uniqueID(t)
	grant := pggrant.Grant{
		Tenant: "tenant-" + suffix, Subject: "subject-" + suffix, Issuer: "issuer",
		Audience: "feed", ClientID: "agent-" + suffix, GrantID: "grant-" + suffix,
		ExpiresAt: time.Now().Add(time.Hour),
	}
	revision, err := grants.Provision(ctx, grant, 0)
	if err != nil {
		t.Fatalf("provision grant: %v", err)
	}
	principal := identity.Principal{
		Tenant: grant.Tenant, Subject: grant.Subject, Issuer: grant.Issuer,
		Audience: grant.Audience, ClientID: grant.ClientID, GrantID: grant.GrantID,
		Revision: revision, Delegated: true, Scopes: []string{"feed:write"}, ExpiresAt: grant.ExpiresAt,
	}
	post := Post{FeedID: "feed-" + suffix, Body: []byte(`{"body":"private post ` + suffix + `"}`)}
	input, err := canonicalPost(post)
	if err != nil {
		t.Fatalf("encode approved post: %v", err)
	}
	key := rpc.ReplayKey{
		Application: applicationID, Tenant: principal.Tenant, Issuer: principal.Issuer,
		Subject: principal.Subject, Client: principal.ClientID, Delegation: delegation,
		Method: postMethod, OperationID: "post-" + suffix,
	}
	approval := pgapproval.Approval{
		ID: "approval-" + suffix, Key: key, GrantID: principal.GrantID,
		Revision: principal.Revision, Digest: rpc.ReplayDigest(input), ExpiresAt: time.Now().Add(10 * time.Minute),
	}
	if err := approvals.Prepare(ctx, approval, input); err != nil {
		t.Fatalf("prepare approval: %v", err)
	}
	if err := approvals.Confirm(ctx, approval); err != nil {
		t.Fatalf("confirm approval: %v", err)
	}
	return principal, approval, post
}

func assertOnce(t *testing.T, ctx context.Context, pool *sql.DB, postID string) {
	t.Helper()
	got := countFor(t, ctx, pool, postID)
	want := [3]int{1, 1, 1}
	if got != want {
		t.Fatalf("post/event/job counts = %v, want %v", got, want)
	}
}

func countFor(t *testing.T, ctx context.Context, pool *sql.DB, postID string) [3]int {
	t.Helper()
	var got [3]int
	queries := [...]string{
		`SELECT count(*) FROM feed_posts WHERE post_id = $1`,
		`SELECT count(*) FROM wire_events WHERE payload->>'post_id' = $1`,
		`SELECT count(*) FROM wire_jobs WHERE job_key = $1`,
	}
	jobKey := "summary/" + postID
	for i, query := range queries {
		arg := postID
		if i == 2 {
			arg = jobKey
		}
		if err := pool.QueryRowContext(ctx, query, arg).Scan(&got[i]); err != nil {
			t.Fatalf("count committed feed effect: %v", err)
		}
	}
	return got
}

func uniqueID(t *testing.T) string {
	t.Helper()
	var value [16]byte
	if _, err := rand.Read(value[:]); err != nil {
		t.Fatal(err)
	}
	return hex.EncodeToString(value[:])
}
