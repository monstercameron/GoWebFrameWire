package pgjob

import (
	"context"
	"database/sql"
	"errors"
	"testing"
	"time"

	"github.com/monstercameron/GoWebFrameWire/providers/sql/internal/pgtest"
	"github.com/monstercameron/GoWebFrameWire/providers/sql/postgres"
)

func TestOrderedClaims(t *testing.T) {
	dsn := pgtest.DSN(t)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	open := func() (*sql.DB, *Queue) {
		t.Helper()
		pool, err := postgres.Open(ctx, dsn)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := pool.Close(); err != nil {
				t.Error(err)
			}
		})
		q, err := New(pool, 3, time.Hour, time.Hour)
		if err != nil {
			t.Fatal(err)
		}
		return pool, q
	}
	db, a := open()
	_, b := open()
	if _, err := db.ExecContext(ctx, Schema); err != nil {
		t.Fatal(err)
	}
	// The second occurrence is due earlier. Neither run_at nor row locks
	// may allow it to overtake its predecessor.
	due := time.Now().Add(-time.Hour)
	for _, row := range []struct {
		scope, key string
		at         time.Time
	}{
		{"one", "009", due}, {"one", "010", due.Add(-time.Minute)}, {"two", "009", due},
	} {
		for range 2 {
			if err := enqueue(ctx, a, db, row.scope, row.key, nil, row.at); err != nil {
				t.Fatal(err)
			}
		}
	}
	claim := func(q *Queue, scope, key string) Job {
		t.Helper()
		j, err := q.ClaimOrdered(ctx, "worker", time.Minute)
		if err != nil || j.Scope != scope || j.Key != key {
			t.Fatalf("claim got %v, %v, want %s/%s", j, err, scope, key)
		}
		return j
	}
	blocked := func() {
		t.Helper()
		if j, err := b.ClaimOrdered(ctx, "worker-b", time.Minute); !errors.Is(err, sql.ErrNoRows) {
			t.Fatalf("claim got %v, %v, want no eligible jobs", j, err)
		}
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback() }() // Release the row on test failure.
	if _, err := tx.ExecContext(ctx, "SELECT 1 FROM wire_jobs WHERE scope='one' AND job_key='009' FOR UPDATE"); err != nil {
		t.Fatal(err)
	}
	other := claim(b, "two", "009")
	if err := b.Ack(ctx, other.Scope, other.Key, other.Generation); err != nil {
		t.Fatal(err)
	}
	blocked()
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	first := claim(a, "one", "009")
	blocked()
	if err := a.Fail(ctx, first.Scope, first.Key, first.Generation, errors.New("transient")); err != nil {
		t.Fatal(err)
	}
	blocked()
	if _, err := db.ExecContext(ctx, "UPDATE wire_jobs SET run_at=clock_timestamp() WHERE scope='one' AND job_key='009'"); err != nil {
		t.Fatal(err)
	}
	retry := claim(b, "one", "009")
	if retry.Attempt != 2 {
		t.Fatalf("attempt got %d, want 2", retry.Attempt)
	}
	if err := b.Fail(ctx, retry.Scope, retry.Key, retry.Generation, Stop(nil)); err != nil {
		t.Fatal(err)
	}
	claim(a, "one", "010")
	blocked()
}
