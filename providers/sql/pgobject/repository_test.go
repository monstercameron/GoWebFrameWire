package pgobject

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/monstercameron/GoWebFrameWire/object"
	"github.com/monstercameron/GoWebFrameWire/providers/sql/internal/pgtest"
	"github.com/monstercameron/GoWebFrameWire/providers/sql/postgres"
)

func TestSchemaAndConstructor(t *testing.T) {
	if !strings.Contains(Schema, "CREATE TABLE wire_object_keys") || !strings.Contains(IntentSchema, "CREATE TABLE wire_object_intents") ||
		!strings.Contains(ObjectSchema, "CREATE TABLE wire_objects") || !strings.Contains(ExpiryIndex, "CREATE INDEX wire_object_intents_expiry") {
		t.Fatal("schema statements do not define all object tables and expiry index")
	}
	if strings.Contains(Schema, "CREATE SCHEMA") {
		t.Fatalf("Schema got %q, want no schema-management statement", Schema)
	}
	if _, err := New(nil); err == nil {
		t.Fatal("got nil error for nil pool")
	}
	if _, err := New(&sql.DB{}); err != nil {
		t.Fatalf("New with a pool got %v, want nil", err)
	}
}

func TestPostgresRepositoryAcrossPools(t *testing.T) {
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
	for _, statement := range []string{Schema, IntentSchema, ObjectSchema, ExpiryIndex} {
		if _, err := dbA.ExecContext(ctx, statement); err != nil {
			t.Fatal(err)
		}
	}
	ra, err := New(dbA)
	if err != nil {
		t.Fatal(err)
	}
	rb, err := New(dbB)
	if err != nil {
		t.Fatal(err)
	}

	t.Run("complete is atomic and key remains reserved", func(t *testing.T) {
		intent := testIntent("intent-complete", "key-complete")
		if err := ra.CreateIntent(ctx, intent); err != nil {
			t.Fatal(err)
		}
		intent.ExpiresAt = intent.ExpiresAt.UTC().Truncate(time.Microsecond)
		gotIntent, err := rb.Intent(ctx, intent.ID)
		if err != nil || gotIntent != intent {
			t.Fatalf("Intent got (%+v, %v), want (%+v, nil)", gotIntent, err, intent)
		}
		obj := testObject(intent, "object-complete")
		if err := rb.Complete(ctx, intent.ID, obj, time.Time{}); err != nil {
			t.Fatal(err)
		}
		gotObject, err := ra.Object(ctx, obj.ID)
		if err != nil || gotObject != obj {
			t.Fatalf("Object got (%+v, %v), want (%+v, nil)", gotObject, err, obj)
		}
		if _, err := ra.Intent(ctx, intent.ID); !errors.Is(err, object.ErrNotFound) {
			t.Fatalf("consumed Intent got %v, want ErrNotFound", err)
		}
		if err := rb.CreateIntent(ctx, testIntent("intent-reuse", intent.StagingKey)); !errors.Is(err, object.ErrInvalidArgument) {
			t.Fatalf("reused staging key got %v, want ErrInvalidArgument", err)
		}
	})

	t.Run("only one pool consumes an intent", func(t *testing.T) {
		intent := testIntent("race", "race-key")
		intent.Scope = object.Scope{Audience: "app", Tenant: "tenant", Subject: "human"}
		if err := ra.CreateIntent(ctx, intent); err != nil {
			t.Fatal(err)
		}
		start := make(chan struct{})
		results := make(chan error, 2)
		for id, repo := range map[string]*Repository{"one": ra, "two": rb} {
			go func() { <-start; results <- repo.Complete(ctx, intent.ID, testObject(intent, id), time.Now()) }()
		}
		close(start)
		first, second := <-results, <-results
		if first != nil {
			first, second = second, first
		}
		if first != nil || !errors.Is(second, object.ErrNotFound) {
			t.Fatalf("concurrent complete = %v and %v, want one success and one miss", first, second)
		}
	})

	t.Run("metadata and duplicate IDs reject without consuming intent", func(t *testing.T) {
		first := testIntent("intent-first", "key-first")
		if err := ra.CreateIntent(ctx, first); err != nil {
			t.Fatal(err)
		}
		if err := ra.Complete(ctx, first.ID, testObject(first, "object-shared"), time.Now()); err != nil {
			t.Fatal(err)
		}
		second := testIntent("intent-second", "key-second")
		if err := rb.CreateIntent(ctx, second); err != nil {
			t.Fatal(err)
		}
		mismatch := testObject(second, "object-shared")
		mismatch.Resource = "other-resource"
		if err := rb.Complete(ctx, second.ID, mismatch, time.Now()); !errors.Is(err, object.ErrVerification) {
			t.Fatalf("mismatched metadata got %v, want ErrVerification", err)
		}
		if err := rb.Complete(ctx, second.ID, testObject(second, "object-shared"), time.Now()); !errors.Is(err, object.ErrInvalidArgument) {
			t.Fatalf("duplicate object ID got %v, want ErrInvalidArgument", err)
		}
		if _, err := ra.Intent(ctx, second.ID); err != nil {
			t.Fatalf("intent after rejected completions got %v, want it retained", err)
		}
	})

	t.Run("a stale cleanup worker cannot delete a reclaimed intent", func(t *testing.T) {
		intent := testIntent("lease-timeout", "lease-timeout-key")
		intent.ExpiresAt = time.Now().Add(-time.Minute)
		if err := ra.CreateIntent(ctx, intent); err != nil {
			t.Fatal(err)
		}
		until := time.Now().Add(time.Minute)
		for _, owner := range []string{"old-worker", "new-worker"} {
			claimed, err := rb.ClaimExpired(ctx, time.Now(), 1, owner, until)
			if err != nil || len(claimed) != 1 || claimed[0].ID != intent.ID {
				t.Fatalf("claim by %s = %v, %v", owner, claimed, err)
			}
			if owner == "old-worker" {
				if _, err := dbA.ExecContext(ctx, `UPDATE wire_object_intents SET claim_until=clock_timestamp()-interval '1 second' WHERE id=$1`, intent.ID); err != nil {
					t.Fatal(err)
				}
			}
		}
		if err := ra.DeleteClaimedIntent(ctx, intent.ID, "old-worker"); !errors.Is(err, object.ErrNotFound) {
			t.Fatalf("stale delete = %v, want ErrNotFound", err)
		}
		if err := ra.ReleaseExpiredClaim(ctx, intent.ID, "old-worker"); !errors.Is(err, object.ErrNotFound) {
			t.Fatalf("stale release = %v, want ErrNotFound", err)
		}
		if err := rb.DeleteClaimedIntent(ctx, intent.ID, "new-worker"); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("database clock expiry and fenced cleanup claim", func(t *testing.T) {
		expired := testIntent("intent-expired", "key-expired")
		if err := ra.CreateIntent(ctx, expired); err != nil {
			t.Fatal(err)
		}
		if _, err := dbA.ExecContext(ctx, `UPDATE wire_object_intents
			SET expires_at = clock_timestamp() - interval '1 second' WHERE id = $1`, expired.ID); err != nil {
			t.Fatal(err)
		}
		if err := rb.Complete(ctx, expired.ID, testObject(expired, "object-expired"), time.Now().Add(24*time.Hour)); !errors.Is(err, object.ErrExpired) {
			t.Fatalf("completion with future caller time got %v, want database-clock ErrExpired", err)
		}
		var leaseUntil time.Time
		if err := dbA.QueryRowContext(ctx, `SELECT clock_timestamp() + interval '1 minute'`).Scan(&leaseUntil); err != nil {
			t.Fatal(err)
		}
		claimed, err := ra.ClaimExpired(ctx, time.Time{}, 1, "owner-a", leaseUntil)
		if err != nil || len(claimed) != 1 || claimed[0].ID != expired.ID {
			t.Fatalf("ClaimExpired got (%+v, %v), want exactly expired intent", claimed, err)
		}
		again, err := rb.ClaimExpired(ctx, time.Time{}, 10, "owner-b", leaseUntil)
		if err != nil || len(again) != 0 {
			t.Fatalf("competing ClaimExpired got (%+v, %v), want empty", again, err)
		}
		if err := rb.Complete(ctx, expired.ID, testObject(expired, "object-claimed"), time.Now()); !errors.Is(err, object.ErrNotFound) {
			t.Fatalf("completion of claimed intent got %v, want ErrNotFound", err)
		}
		if err := rb.DeleteClaimedIntent(ctx, expired.ID, "owner-b"); !errors.Is(err, object.ErrNotFound) {
			t.Fatalf("wrong owner delete got %v, want ErrNotFound", err)
		}
		if err := ra.ReleaseExpiredClaim(ctx, expired.ID, "owner-a"); err != nil {
			t.Fatal(err)
		}
		if err := rb.DeleteClaimedIntent(ctx, expired.ID, "owner-a"); !errors.Is(err, object.ErrNotFound) {
			t.Fatalf("released owner delete got %v, want ErrNotFound", err)
		}
		reclaimed, err := rb.ClaimExpired(ctx, time.Time{}, 1, "owner-c", leaseUntil)
		if err != nil || len(reclaimed) != 1 || reclaimed[0].ID != expired.ID {
			t.Fatalf("reclaim after release = %v, %v", reclaimed, err)
		}
		if err := ra.DeleteClaimedIntent(ctx, expired.ID, "owner-a"); !errors.Is(err, object.ErrNotFound) {
			t.Fatalf("old claimant delete = %v, want ErrNotFound", err)
		}
		if err := rb.DeleteClaimedIntent(ctx, expired.ID, "owner-c"); err != nil {
			t.Fatalf("owner delete after claim got %v, want nil", err)
		}
		if _, err := rb.Intent(ctx, expired.ID); !errors.Is(err, object.ErrNotFound) {
			t.Fatalf("deleted Intent got %v, want ErrNotFound", err)
		}
		if err := rb.CreateIntent(ctx, testIntent("intent-key-still-used", expired.StagingKey)); !errors.Is(err, object.ErrInvalidArgument) {
			t.Fatalf("reused cleaned key got %v, want ErrInvalidArgument", err)
		}
	})
}

func testIntent(id, key string) object.Intent {
	return object.Intent{
		ID: id, StagingKey: key,
		Scope:    object.Scope{Audience: "audience", Tenant: "tenant", Issuer: "issuer", Subject: "subject", ClientID: "client", GrantID: "grant", Revision: 1},
		Resource: "resource", Size: 123, MediaType: "application/octet-stream", ExpiresAt: time.Now().Add(time.Hour),
	}
}

func testObject(intent object.Intent, id string) object.Object {
	return object.Object{ID: id, Scope: intent.Scope, Resource: intent.Resource, Key: intent.StagingKey,
		Version: "version-1", Size: intent.Size, MediaType: intent.MediaType}
}
