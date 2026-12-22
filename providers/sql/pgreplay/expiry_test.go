package pgreplay

import (
	"context"
	"database/sql"
	"testing"
	"time"

	"github.com/monstercameron/GoWebFrameWerks/rpc"

	"github.com/monstercameron/GoWebFrameWire/providers/sql/internal/pgtest"
	"github.com/monstercameron/GoWebFrameWire/providers/sql/postgres"
)

// TestLateDuplicateAtRecordExpiry uses the reference windows: a 24-hour retry
// window and a 7-day record. The row is aged in place of waiting. A retry at
// the end of the window replays. After the record expires two instances race
// the same operation: one may run it again, and only the application's
// permanent unique key stops a second effect.
func TestLateDuplicateAtRecordExpiry(t *testing.T) {
	const retryWindow, retention = 24 * time.Hour, 7 * 24 * time.Hour
	dsn := pgtest.DSN(t)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	var pools [2]*sql.DB
	for i := range pools {
		db, err := postgres.Open(ctx, dsn)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = db.Close() })
		pools[i] = db
	}
	for _, ddl := range []string{Schema, "CREATE TABLE effects (operation_id text PRIMARY KEY)"} {
		if _, err := pools[0].ExecContext(ctx, ddl); err != nil {
			t.Fatal(err)
		}
	}
	key := replayKey(randomOperationID(t))
	digest := rpc.ReplayDigest([]byte("request"))

	// attempt returns the claim state and whether the effect was new.
	attempt := func(db *sql.DB, receipt string) (rpc.ReplayOutcome, bool, error) {
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			return rpc.ReplayOutcome{}, false, err
		}
		defer func() { _ = tx.Rollback() }()
		out, err := New(tx).Claim(ctx, key, digest, time.Now().Add(time.Minute))
		if err != nil || out.State != rpc.ReplayAcquired {
			return out, false, err
		}
		res, err := tx.ExecContext(ctx, "INSERT INTO effects VALUES ($1) ON CONFLICT DO NOTHING", key.OperationID)
		if err != nil {
			return out, false, err
		}
		n, err := res.RowsAffected()
		if err != nil {
			return out, false, err
		}
		if err := out.Claim.Complete(ctx, rpc.ReplayResult{Version: 1, Status: 201, PublicBytes: []byte(receipt), ExpiresAt: time.Now().Add(retention)}); err != nil {
			return out, false, err
		}
		if err := out.Claim.Commit(ctx); err != nil {
			return out, false, err
		}
		return out, n == 1, tx.Commit()
	}
	age := func(by time.Duration) {
		t.Helper()
		if _, err := pools[0].ExecContext(ctx, "UPDATE wire_replay SET expires_at = expires_at - $1::double precision * interval '1 second'", by.Seconds()); err != nil {
			t.Fatal(err)
		}
	}

	if out, fresh, err := attempt(pools[0], "first"); err != nil || out.State != rpc.ReplayAcquired || !fresh {
		t.Fatalf("first attempt = %v, %t, %v", out.State, fresh, err)
	}
	age(retryWindow)
	if out, _, err := attempt(pools[1], "retry"); err != nil || out.State != rpc.ReplayReplayed || string(out.Result.PublicBytes) != "first" {
		t.Fatalf("retry at the end of the window = %v, %v, want the first result", out.State, err)
	}
	age(retention - retryWindow - time.Minute)
	if out, _, err := attempt(pools[1], "retry"); err != nil || out.State != rpc.ReplayReplayed {
		t.Fatalf("retry a minute before expiry = %v, %v, want a replay", out.State, err)
	}

	age(time.Minute)
	type result struct {
		out   rpc.ReplayOutcome
		fresh bool
		err   error
	}
	results := make(chan result, len(pools))
	for _, db := range pools {
		go func() {
			out, fresh, err := attempt(db, "late")
			results <- result{out, fresh, err}
		}()
	}
	acquired, replayed := 0, 0
	for range pools {
		r := <-results
		if r.err != nil {
			t.Fatal(r.err)
		}
		if r.fresh {
			t.Error("a late duplicate repeated the effect")
		}
		switch r.out.State {
		case rpc.ReplayAcquired:
			acquired++
		case rpc.ReplayReplayed:
			replayed++
			if got := string(r.out.Result.PublicBytes); got != "late" {
				t.Errorf("replay after expiry returned %q, want the new result", got)
			}
		default:
			t.Errorf("late duplicate state = %v", r.out.State)
		}
	}
	if acquired != 1 || replayed != 1 {
		t.Errorf("late duplicates: %d acquired and %d replayed, want 1 and 1", acquired, replayed)
	}
}
