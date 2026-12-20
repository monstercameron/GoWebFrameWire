package pgevent

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"testing"
	"time"
)

func TestPruneGapRecoveryAndRepeatedBatches(t *testing.T) {
	ctx, db, topic := retentionTopic(t)
	const stream = "retention-batches"
	for i := range 7 {
		if _, err := publish(ctx, db, topic, stream, fmt.Sprintf("event-%d", i+1)); err != nil {
			t.Fatal(err)
		}
	}

	for i, want := range []int{2, 2, 1} {
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		got, err := topic.Prune(ctx, tx, stream, 5, 2)
		if err != nil || got != want {
			_ = tx.Rollback()
			t.Fatalf("Prune batch %d got (%d, %v), want (%d, nil)", i+1, got, err, want)
		}
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
	}

	var sequence, oldest int64
	if err := db.QueryRowContext(ctx, `SELECT sequence, oldest_sequence FROM wire_event_heads WHERE stream = $1`, stream).Scan(&sequence, &oldest); err != nil {
		t.Fatal(err)
	}
	if sequence != 7 || oldest != 6 {
		t.Fatalf("head watermarks got (%d, %d), want (7, 6)", sequence, oldest)
	}
	if got := retentionCount(t, ctx, db, stream); got != 2 {
		t.Fatalf("retained rows got %d, want 2", got)
	}
	if _, err := topic.Read(ctx, stream, 0, 10); !errors.Is(err, ErrGap) {
		t.Fatalf("Read from expired cursor got %v, want ErrGap", err)
	}
	got, err := topic.Read(ctx, stream, 5, 10)
	if err != nil || len(got) != 2 || got[0].Sequence != 6 || got[1].Sequence != 7 {
		t.Fatalf("Read from recovered cursor got (%v, %v), want sequences 6 and 7", got, err)
	}

	// A request beyond the current head prunes only existing rows and keeps the
	// head so later publications cannot restart at sequence one.
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := topic.Prune(ctx, tx, stream, math.MaxInt64, 10); err != nil || got != 2 {
		_ = tx.Rollback()
		t.Fatalf("Prune remaining events got (%d, %v), want (2, nil)", got, err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if got := retentionCount(t, ctx, db, stream); got != 0 {
		t.Fatalf("rows after full prune got %d, want 0", got)
	}
	if event, err := publish(ctx, db, topic, stream, "after retention"); err != nil || event.Sequence != 8 {
		t.Fatalf("publish after retention got (%+v, %v), want sequence 8", event, err)
	}
}

func TestPruneRefusesHoles(t *testing.T) {
	ctx, db, topic := retentionTopic(t)
	const stream = "retention-hole"
	for i := range 3 {
		if _, err := publish(ctx, db, topic, stream, fmt.Sprintf("event-%d", i+1)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := db.ExecContext(ctx, `DELETE FROM wire_events WHERE stream = $1 AND sequence = 2`, stream); err != nil {
		t.Fatal(err)
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if got, err := topic.Prune(ctx, tx, stream, 3, 3); got != 0 || !errors.Is(err, ErrGap) {
		t.Fatalf("Prune across hole got (%d, %v), want (0, ErrGap)", got, err)
	}
	if got := retentionCount(t, ctx, tx, stream); got != 2 {
		t.Fatalf("rows after refused prune got %d, want 2", got)
	}
	var oldest int64
	if err := tx.QueryRowContext(ctx, `SELECT oldest_sequence FROM wire_event_heads WHERE stream = $1`, stream).Scan(&oldest); err != nil {
		t.Fatal(err)
	}
	if oldest != 1 {
		t.Fatalf("oldest_sequence after refused prune got %d, want 1", oldest)
	}
}

func TestPruneRollbackKeepsRowsAndWatermark(t *testing.T) {
	ctx, db, topic := retentionTopic(t)
	const stream = "retention-rollback"
	for i := range 3 {
		if _, err := publish(ctx, db, topic, stream, fmt.Sprintf("event-%d", i+1)); err != nil {
			t.Fatal(err)
		}
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := topic.Prune(ctx, tx, stream, 2, 2); err != nil || got != 2 {
		t.Fatalf("Prune before rollback got (%d, %v), want (2, nil)", got, err)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	if got := retentionCount(t, ctx, db, stream); got != 3 {
		t.Fatalf("rows after rollback got %d, want 3", got)
	}
	var oldest int64
	if err := db.QueryRowContext(ctx, `SELECT oldest_sequence FROM wire_event_heads WHERE stream = $1`, stream).Scan(&oldest); err != nil {
		t.Fatal(err)
	}
	if oldest != 1 {
		t.Fatalf("oldest_sequence after rollback got %d, want 1", oldest)
	}

	tx, err = db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := topic.Prune(ctx, tx, stream, 2, 2); err != nil || got != 2 {
		_ = tx.Rollback()
		t.Fatalf("Prune retry got (%d, %v), want (2, nil)", got, err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if got := retentionCount(t, ctx, db, stream); got != 1 {
		t.Fatalf("rows after committed prune got %d, want 1", got)
	}
}

func TestPruneSerializesWithPublisher(t *testing.T) {
	ctx, db, topic := retentionTopic(t)
	const stream = "retention-writer"
	if _, err := publish(ctx, db, topic, stream, "first"); err != nil {
		t.Fatal(err)
	}

	pruneTx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := topic.Prune(ctx, pruneTx, stream, 1, 1); err != nil || got != 1 {
		_ = pruneTx.Rollback()
		t.Fatalf("Prune while holding head got (%d, %v), want (1, nil)", got, err)
	}

	writerTx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer writerTx.Rollback()
	var writerPID int
	if err := writerTx.QueryRowContext(ctx, `SELECT pg_backend_pid()`).Scan(&writerPID); err != nil {
		t.Fatal(err)
	}
	started := make(chan struct{})
	finished := make(chan error, 1)
	go func() {
		close(started)
		_, err := topic.Publish(ctx, writerTx, stream, "second")
		finished <- err
	}()
	<-started

	deadline := time.NewTimer(5 * time.Second)
	defer deadline.Stop()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	blocked := false
	for !blocked {
		var blockers int
		if err := db.QueryRowContext(ctx, `SELECT cardinality(pg_blocking_pids($1))`, writerPID).Scan(&blockers); err != nil {
			t.Fatal(err)
		}
		blocked = blockers > 0
		if blocked {
			break
		}
		select {
		case err := <-finished:
			t.Fatalf("publisher completed before prune released head: %v", err)
		case <-ticker.C:
		case <-deadline.C:
			t.Fatal("publisher did not block on the locked stream head")
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}

	if err := pruneTx.Commit(); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-finished:
		if err != nil {
			t.Fatalf("publisher after prune commit: %v", err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if err := writerTx.Commit(); err != nil {
		t.Fatal(err)
	}
	if got := retentionCount(t, ctx, db, stream); got != 1 {
		t.Fatalf("rows after prune and publish got %d, want 1", got)
	}
	var sequence, oldest int64
	if err := db.QueryRowContext(ctx, `SELECT sequence, oldest_sequence FROM wire_event_heads WHERE stream = $1`, stream).Scan(&sequence, &oldest); err != nil {
		t.Fatal(err)
	}
	if sequence != 2 || oldest != 2 {
		t.Fatalf("head after competing prune and publish got (%d, %d), want (2, 2)", sequence, oldest)
	}
}

func TestPruneRejectsInvalidBounds(t *testing.T) {
	topic := &Topic[string]{}
	tx := &sql.Tx{}
	for _, tc := range []struct {
		name    string
		through uint64
		limit   int
	}{
		{name: "zero limit", through: 1, limit: 0},
		{name: "oversized limit", through: 1, limit: MaxPageSize + 1},
		{name: "sequence overflow", through: math.MaxInt64 + 1, limit: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := topic.Prune(t.Context(), tx, "stream", tc.through, tc.limit); !errors.Is(err, errInvalidInput) {
				t.Fatalf("Prune got %v, want invalid input", err)
			}
		})
	}
}

func retentionTopic(t *testing.T) (context.Context, *sql.DB, *Topic[string]) {
	t.Helper()
	ctx, db := testDatabase(t)
	topic, err := New[string](db)
	if err != nil {
		t.Fatal(err)
	}
	return ctx, db, topic
}

func retentionCount(t *testing.T, ctx context.Context, queryer interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}, stream string) int {
	t.Helper()
	var count int
	if err := queryer.QueryRowContext(ctx, `SELECT count(*) FROM wire_events WHERE stream = $1`, stream).Scan(&count); err != nil {
		t.Fatal(err)
	}
	return count
}
