package pgcache

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/monstercameron/GoWebFrameWire/cache"
	"github.com/monstercameron/GoWebFrameWire/providers/sql/pgevent"
)

var _ Topic = (*pgevent.Topic[Invalidation])(nil)

const integrationApp = "integration"

func TestPostgresInvalidation(t *testing.T) {
	ctx, db := integrationDatabase(t)
	topic, err := pgevent.New[Invalidation](db)
	if err != nil {
		t.Fatal(err)
	}
	// Two keys in different shards make one write span two streams.
	first := cache.Key{Scope: "tenant-a/user-a", Name: "post"}
	second := cache.Key{Scope: "tenant-a/user-a", Name: "list-0"}
	for i := 1; shardFor(second) == shardFor(first); i++ {
		second.Name = fmt.Sprintf("list-%d", i)
	}
	if shardFor(first) > shardFor(second) {
		first, second = second, first
	}
	keys := []cache.Key{second, first}

	if _, err := db.ExecContext(ctx, `INSERT INTO posts (id, body) VALUES ('1', 'old')`); err != nil {
		t.Fatal(err)
	}
	backend, err := cache.New(cache.Limits[string]{Entries: 8, Bytes: 4096, Pending: 4})
	if err != nil {
		t.Fatal(err)
	}
	replica, err := New(integrationApp, backend, topic)
	if err != nil {
		t.Fatal(err)
	}
	// recover rebuilds the replica from watermarks read in one snapshot.
	recoverReplica := func(t *testing.T) {
		t.Helper()
		tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback()
		watermarks, err := Watermarks(ctx, tx, topic, integrationApp)
		if err != nil {
			t.Fatal(err)
		}
		if err := replica.Reset(ctx, watermarks); err != nil {
			t.Fatal(err)
		}
		if err := replica.CatchUp(ctx); err != nil {
			t.Fatal(err)
		}
	}
	body := func(ctx context.Context) (string, error) {
		var got string
		err := db.QueryRowContext(ctx, `SELECT body FROM posts WHERE id = '1'`).Scan(&got)
		return got, err
	}
	warm := func(t *testing.T) {
		t.Helper()
		for _, key := range keys {
			if _, err := replica.Load(ctx, key, time.Minute, body); err != nil {
				t.Fatal(err)
			}
		}
	}
	wantCache := func(t *testing.T, value string, hit bool) {
		t.Helper()
		for _, key := range keys {
			got, gotHit, err := replica.Lookup(ctx, key)
			if err != nil || gotHit != hit || got != value {
				t.Fatalf("Lookup(%v) got (%q, %v, %v), want (%q, %v, nil)", key, got, gotHit, err, value, hit)
			}
		}
	}
	wantStored := func(t *testing.T, value string, events int) {
		t.Helper()
		if got, err := body(ctx); err != nil || got != value {
			t.Fatalf("stored body got (%q, %v), want %q", got, err, value)
		}
		var got int
		if err := db.QueryRowContext(ctx, `SELECT count(*) FROM wire_events`).Scan(&got); err != nil {
			t.Fatal(err)
		}
		if got != events {
			t.Fatalf("stored events got %d, want %d", got, events)
		}
	}
	// write updates the application row, then publishes on the same transaction.
	write := func(t *testing.T, value string) (*sql.Tx, error) {
		t.Helper()
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = tx.Rollback() })
		if _, err := tx.ExecContext(ctx, `UPDATE posts SET body = $1 WHERE id = '1'`, value); err != nil {
			t.Fatal(err)
		}
		return tx, Publish(ctx, tx, topic, integrationApp, keys)
	}

	recoverReplica(t)
	warm(t)

	t.Run("rollback keeps the row, log and cache", func(t *testing.T) {
		tx, err := write(t, "discarded")
		if err != nil {
			t.Fatal(err)
		}
		if err := tx.Rollback(); err != nil {
			t.Fatal(err)
		}
		if err := replica.CatchUp(ctx); err != nil {
			t.Fatal(err)
		}
		wantStored(t, "old", 0)
		wantCache(t, "old", true)
	})

	t.Run("commit changes the row and evicts on catch up", func(t *testing.T) {
		tx, err := write(t, "new")
		if err != nil {
			t.Fatal(err)
		}
		if err := replica.CatchUp(ctx); err != nil {
			t.Fatal(err)
		}
		wantStored(t, "old", 0)
		wantCache(t, "old", true)
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
		wantStored(t, "new", 2)
		wantCache(t, "old", true)
		if err := replica.CatchUp(ctx); err != nil {
			t.Fatal(err)
		}
		wantCache(t, "", false)
		warm(t)
		wantCache(t, "new", true)
	})

	t.Run("later shard failure rolls back the write and earlier shard", func(t *testing.T) {
		failing := streamName(integrationApp, shardFor(second))
		for _, statement := range []string{
			`CREATE FUNCTION fail_event() RETURNS trigger LANGUAGE plpgsql AS 'BEGIN RAISE EXCEPTION ''forced event insert failure''; END;'`,
			`CREATE TRIGGER fail_event BEFORE INSERT ON wire_events FOR EACH ROW WHEN (NEW.stream = '` + failing + `') EXECUTE FUNCTION fail_event()`,
		} {
			if _, err := db.ExecContext(ctx, statement); err != nil {
				t.Fatal(err)
			}
		}
		t.Cleanup(func() {
			if _, err := db.ExecContext(ctx, `DROP FUNCTION fail_event() CASCADE`); err != nil {
				t.Errorf("remove failing trigger: %v", err)
			}
		})
		tx, err := write(t, "partial")
		if err == nil {
			t.Fatal("got nil error for forced event insert failure")
		}
		if err := tx.Commit(); err == nil {
			t.Fatal("got nil error committing a failed transaction")
		}
		if err := replica.CatchUp(ctx); err != nil {
			t.Fatal(err)
		}
		wantStored(t, "new", 2)
		wantCache(t, "new", true)
	})

	t.Run("concurrent writers share one shard lock order", func(t *testing.T) {
		const writers = 24
		errs := make(chan error, writers)
		var wg sync.WaitGroup
		for i := range writers {
			order := slices.Clone(keys)
			if i%2 == 0 {
				slices.Reverse(order)
			}
			wg.Go(func() {
				tx, err := db.BeginTx(ctx, nil)
				if err != nil {
					errs <- err
					return
				}
				defer tx.Rollback()
				if err := Publish(ctx, tx, topic, integrationApp, order); err != nil {
					errs <- err
					return
				}
				errs <- tx.Commit()
			})
		}
		wg.Wait()
		close(errs)
		for err := range errs {
			if err != nil {
				t.Fatal(err)
			}
		}
		wantStored(t, "new", 2+2*writers)
		if err := replica.CatchUp(ctx); err != nil {
			t.Fatal(err)
		}
		wantCache(t, "", false)
	})

	t.Run("retention gap distrusts the replica until recovery", func(t *testing.T) {
		warm(t)
		tx, err := write(t, "expired")
		if err != nil {
			t.Fatal(err)
		}
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
		retention, err := db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer retention.Rollback()
		for _, statement := range []string{
			`UPDATE wire_event_heads SET oldest_sequence = sequence + 1`,
			`DELETE FROM wire_events`,
		} {
			if _, err := retention.ExecContext(ctx, statement); err != nil {
				t.Fatal(err)
			}
		}
		if err := retention.Commit(); err != nil {
			t.Fatal(err)
		}
		if err := replica.CatchUp(ctx); !errors.Is(err, pgevent.ErrGap) {
			t.Fatalf("CatchUp after retention got %v, want ErrGap", err)
		}
		wantCache(t, "", false)
		recoverReplica(t)
		warm(t)
		wantCache(t, "expired", true)
	})
}

func TestPostgresUnwatchedReplicaBoundedStaleness(t *testing.T) {
	ctx, dbA := integrationDatabase(t)
	topicA, err := pgevent.New[Invalidation](dbA)
	if err != nil {
		t.Fatal(err)
	}
	dsn := os.Getenv("WIRE_POSTGRES_DSN")
	config, err := pgx.ParseConfig(dsn)
	if err != nil {
		t.Fatal("invalid WIRE_POSTGRES_DSN")
	}
	// A second SQL pool and a separate cache backend represent an independent replica.
	var schema string
	if err := dbA.QueryRowContext(ctx, `SELECT current_schema()`).Scan(&schema); err != nil {
		t.Fatal("read integration schema", err)
	}
	config.RuntimeParams["search_path"] = schema
	dbB := stdlib.OpenDB(*config)
	dbB.SetMaxOpenConns(4)
	t.Cleanup(func() { _ = dbB.Close() })
	topicB, err := pgevent.New[Invalidation](dbB)
	if err != nil {
		t.Fatal(err)
	}
	key := cache.Key{Scope: "tenant-a/user-a", Name: "unwatched-list"}
	if _, err := dbA.ExecContext(ctx, `INSERT INTO posts (id, body) VALUES ('1', 'old')`); err != nil {
		t.Fatal(err)
	}
	newReplica := func(topic Topic) *Cache[string] {
		t.Helper()
		backend, err := cache.New(cache.Limits[string]{Entries: 8, Bytes: 4096, Pending: 4})
		if err != nil {
			t.Fatal(err)
		}
		replica, err := New(integrationApp, backend, topic)
		if err != nil {
			t.Fatal(err)
		}
		return replica
	}
	replicaA, replicaB := newReplica(topicA), newReplica(topicB)
	watermarks := func(tx *sql.Tx) [ShardCount]uint64 {
		t.Helper()
		got, err := Watermarks(ctx, tx, topicA, integrationApp)
		if err != nil {
			t.Fatal(err)
		}
		return got
	}
	for _, replica := range []*Cache[string]{replicaA, replicaB} {
		tx, err := dbA.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
		if err != nil {
			t.Fatal(err)
		}
		marks := watermarks(tx)
		_ = tx.Rollback()
		if err := replica.Reset(ctx, marks); err != nil {
			t.Fatal(err)
		}
		if err := replica.CatchUp(ctx); err != nil {
			t.Fatal(err)
		}
	}
	loadBody := func(ctx context.Context) (string, error) {
		var body string
		err := dbB.QueryRowContext(ctx, `SELECT body FROM posts WHERE id = '1'`).Scan(&body)
		return body, err
	}
	if _, err := replicaB.Load(ctx, key, time.Minute, loadBody); err != nil {
		t.Fatal(err)
	}
	if _, err := replicaA.Load(ctx, key, time.Minute, loadBody); err != nil {
		t.Fatal(err)
	}
	const pollInterval = 100 * time.Millisecond
	runCtx, stop := context.WithCancel(ctx)
	runDone := make(chan error, 1)
	go func() { runDone <- replicaB.Run(runCtx, pollInterval) }()
	defer func() {
		stop()
		if err := <-runDone; err != nil {
			t.Errorf("replica B Run() = %v, want nil", err)
		}
	}()
	// Replica B has no notification subscription. A commits the row and durable
	// invalidation; B must evict it on its next bounded poll.
	writeTx, err := dbA.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := writeTx.ExecContext(ctx, `UPDATE posts SET body = 'new' WHERE id = '1'`); err != nil {
		t.Fatal(err)
	}
	if err := Publish(ctx, writeTx, topicA, integrationApp, []cache.Key{key}); err != nil {
		t.Fatal(err)
	}
	if err := writeTx.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := replicaA.CatchUp(ctx); err != nil {
		t.Fatal(err)
	}
	if _, hit, err := replicaA.Lookup(ctx, key); err != nil || hit {
		t.Fatalf("replica A Lookup() = (hit %v, err %v), want miss after catch-up", hit, err)
	}
	deadline := time.NewTimer(time.Second)
	defer deadline.Stop()
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()
	for {
		_, hit, err := replicaB.Lookup(ctx, key)
		if err != nil {
			t.Fatal(err)
		}
		if !hit {
			break
		}
		select {
		case <-deadline.C:
			t.Fatal("unwatched replica kept the stale list cache beyond 1 second")
		case <-ticker.C:
		}
	}
	if got, err := replicaB.Load(ctx, key, time.Minute, loadBody); err != nil || got != "new" {
		t.Fatalf("replica B reload after eviction = (%q, %v), want (new, nil)", got, err)
	}
}

// integrationDatabase installs the schema in a new namespace that only this
// package's pool can see, and drops it afterwards.
func integrationDatabase(t *testing.T) (context.Context, *sql.DB) {
	t.Helper()
	dsn := os.Getenv("WIRE_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("WIRE_POSTGRES_DSN is not set")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	t.Cleanup(cancel)
	config, err := pgx.ParseConfig(dsn)
	if err != nil {
		t.Fatal("invalid WIRE_POSTGRES_DSN")
	}
	var suffix [8]byte
	if _, err := rand.Read(suffix[:]); err != nil {
		t.Fatal(err)
	}
	namespace := "pgcache_test_" + hex.EncodeToString(suffix[:])
	config.RuntimeParams["search_path"] = namespace
	db := stdlib.OpenDB(*config)
	db.SetMaxOpenConns(8)
	t.Cleanup(func() { _ = db.Close() })
	if _, err := db.ExecContext(ctx, `CREATE SCHEMA `+namespace); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if _, err := db.ExecContext(context.Background(), `DROP SCHEMA `+namespace+` CASCADE`); err != nil {
			t.Errorf("drop test schema: %v", err)
		}
	})
	for _, statement := range []string{pgevent.HeadSchema, pgevent.EventSchema, `CREATE TABLE posts (id text PRIMARY KEY, body text NOT NULL)`} {
		if _, err := db.ExecContext(ctx, statement); err != nil {
			t.Fatalf("install test schema: %v", err)
		}
	}
	return ctx, db
}
