package pgevent

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/monstercameron/GoWebFrameWire/providers/sql/internal/pgtest"
	"github.com/monstercameron/GoWebFrameWire/providers/sql/postgres"
)

func TestLimitsAndInvalidInput(t *testing.T) {
	if MaxPayloadBytes != 1<<20 || MaxPageSize != 32 {
		t.Fatalf("limits got (%d, %d), want (%d, %d)", MaxPayloadBytes, MaxPageSize, 1<<20, 32)
	}
	if _, err := New[string](nil); err == nil {
		t.Fatal("got nil error for nil pool")
	}
	topic := &Topic[string]{}
	for _, stream := range []string{"", "bad\x00stream", "\xff", strings.Repeat("x", 1025)} {
		if _, err := topic.Publish(t.Context(), &sql.Tx{}, stream, "event"); !errors.Is(err, errInvalidInput) {
			t.Fatalf("Publish with invalid stream got %v, want invalid input", err)
		}
	}
	if _, err := topic.Publish(t.Context(), nil, "stream", "value"); !errors.Is(err, errInvalidInput) {
		t.Fatalf("Publish with nil transaction got %v, want invalid input", err)
	}
	if _, err := topic.Head(t.Context(), nil, "stream"); !errors.Is(err, errInvalidInput) {
		t.Fatalf("Head with nil transaction got %v, want invalid input", err)
	}
}

func TestSchemaStatements(t *testing.T) {
	tests := []struct {
		name  string
		ddl   string
		table string
	}{
		{name: "heads", ddl: HeadSchema, table: "wire_event_heads"},
		{name: "events", ddl: EventSchema, table: "wire_events"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if !strings.HasPrefix(tc.ddl, "CREATE TABLE "+tc.table+" (") {
				t.Fatalf("DDL got %q, want CREATE TABLE %s", tc.ddl, tc.table)
			}
			if strings.Contains(tc.ddl, ";") || strings.Contains(tc.ddl, "public.") {
				t.Fatalf("DDL got %q, want one statement without a fixed schema", tc.ddl)
			}
		})
	}
}

func TestPostgresTopic(t *testing.T) {
	ctx, db := testDatabase(t)
	topic, err := New[string](db)
	if err != nil {
		t.Fatal(err)
	}

	t.Run("caller commit and rollback decide publication", func(t *testing.T) {
		const stream = "ownership"
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback()
		if _, err := topic.Publish(ctx, tx, stream, "discarded"); err != nil {
			t.Fatal(err)
		}
		if got, err := topic.Read(ctx, stream, 0, 10); err != nil || len(got) != 0 {
			t.Fatalf("uncommitted read got (%v, %v), want empty", got, err)
		}
		if got, err := topic.Head(ctx, tx, stream); err != nil || got != 1 {
			t.Fatalf("head inside publisher got (%d, %v), want 1", got, err)
		}
		if err := tx.Rollback(); err != nil {
			t.Fatal(err)
		}
		if got := countRows(t, ctx, db, `SELECT count(*) FROM wire_event_heads WHERE stream = $1`, stream); got != 0 {
			t.Fatalf("head rows after rollback got %d, want 0", got)
		}
		event, err := publish(ctx, db, topic, stream, "kept")
		if err != nil || event.Sequence != 1 || event.ID == "" {
			t.Fatalf("publish after rollback got (%+v, %v), want sequence 1", event, err)
		}
		got, err := topic.Read(ctx, stream, 0, 10)
		if err != nil || len(got) != 1 || got[0] != event {
			t.Fatalf("committed read got (%v, %v), want %v", got, err, event)
		}
	})

	t.Run("failed append leaves the head unchanged even if committed", func(t *testing.T) {
		const stream = "append-failure"
		if _, err := publish(ctx, db, topic, stream, "first"); err != nil {
			t.Fatal(err)
		}
		canceled, cancel := context.WithCancel(ctx)
		cancel()
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback()
		if _, err := topic.Publish(canceled, tx, stream, "canceled"); !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled publish got %v, want context canceled", err)
		}
		// The driver may or may not leave tx usable; neither may move the head.
		_ = tx.Commit()

		for _, statement := range []string{
			`CREATE FUNCTION fail_event() RETURNS trigger LANGUAGE plpgsql AS 'BEGIN RAISE EXCEPTION ''forced event insert failure''; END;'`,
			`CREATE TRIGGER fail_event BEFORE INSERT ON wire_events FOR EACH ROW WHEN (NEW.stream = 'append-failure') EXECUTE FUNCTION fail_event()`,
		} {
			if _, err := db.ExecContext(ctx, statement); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := publish(ctx, db, topic, stream, "must roll back"); err == nil {
			t.Fatal("got nil error for forced event insert failure")
		}
		if got := countRows(t, ctx, db, `SELECT sequence FROM wire_event_heads WHERE stream = $1`, stream); got != 1 {
			t.Fatalf("head after failed publishes got %d, want 1", got)
		}
	})

	t.Run("ordered concurrent writers and bounded pages", func(t *testing.T) {
		const stream, writers = "concurrent", 32
		errs := make(chan error, writers)
		var wg sync.WaitGroup
		for i := range writers {
			wg.Go(func() {
				_, err := publish(ctx, db, topic, stream, fmt.Sprintf("value-%02d", i))
				errs <- err
			})
		}
		wg.Wait()
		close(errs)
		for err := range errs {
			if err != nil {
				t.Fatal(err)
			}
		}
		first, err := topic.Read(ctx, stream, 0, 7)
		if err != nil || len(first) != 7 || first[0].Sequence != 1 || first[6].Sequence != 7 {
			t.Fatalf("first page got (%v, %v), want sequences 1 through 7", first, err)
		}
		second, err := topic.Read(ctx, stream, 7, MaxPageSize)
		if err != nil || len(second) != writers-7 || second[0].Sequence != 8 || second[len(second)-1].Sequence != writers {
			t.Fatalf("second page got (%v, %v), want sequences 8 through %d", second, err, writers)
		}
	})

	t.Run("missed wake replay and independent reader acknowledgements", func(t *testing.T) {
		const stream = "independent-readers"
		for _, value := range []string{"one", "two", "three"} {
			if _, err := publish(ctx, db, topic, stream, value); err != nil {
				t.Fatal(err)
			}
		}
		// No listener was active during publication. Durable reads recover every
		// event, and each reader's cursor advances only after its own acceptance.
		readerA, err := topic.Read(ctx, stream, 0, MaxPageSize)
		if err != nil || len(readerA) != 3 {
			t.Fatalf("reader A replay got (%v, %v), want three events", readerA, err)
		}
		ackA := readerA[0].Sequence
		readerB, err := topic.Read(ctx, stream, 0, MaxPageSize)
		if err != nil || len(readerB) != 3 {
			t.Fatalf("reader B replay got (%v, %v), want three events", readerB, err)
		}
		ackB := readerB[1].Sequence
		if ackA != 1 || ackB != 2 {
			t.Fatalf("reader acknowledgements got (%d, %d), want (1, 2)", ackA, ackB)
		}
		// Reopening each reader from its own durable acknowledgement neither
		// skips the other's events nor advances a cursor on read failure.
		replayA, err := topic.Read(ctx, stream, ackA, MaxPageSize)
		if err != nil || len(replayA) != 2 || replayA[0].ID != readerA[1].ID {
			t.Fatalf("reader A resume got (%v, %v), want events two and three", replayA, err)
		}
		replayB, err := topic.Read(ctx, stream, ackB, MaxPageSize)
		if err != nil || len(replayB) != 1 || replayB[0].ID != readerB[2].ID {
			t.Fatalf("reader B resume got (%v, %v), want event three", replayB, err)
		}
	})

	t.Run("lost events and unknown cursors report a gap", func(t *testing.T) {
		tests := []struct {
			name   string
			damage []string
			after  uint64
			limit  int
			want   int // events returned; -1 means ErrGap
		}{
			{name: "intact", after: 0, limit: 10, want: 3},
			{name: "caught up", after: 3, limit: 10, want: 0},
			{name: "ahead of head", after: 4, limit: 10, want: -1},
			{name: "expired", damage: []string{`DELETE FROM wire_events WHERE stream = $1 AND sequence = 1`, `UPDATE wire_event_heads SET oldest_sequence = 2 WHERE stream = $1`}, after: 0, limit: 10, want: -1},
			{name: "retained", damage: []string{`DELETE FROM wire_events WHERE stream = $1 AND sequence = 1`, `UPDATE wire_event_heads SET oldest_sequence = 2 WHERE stream = $1`}, after: 1, limit: 10, want: 2},
			{name: "everything expired", damage: []string{`DELETE FROM wire_events WHERE stream = $1`, `UPDATE wire_event_heads SET oldest_sequence = 4 WHERE stream = $1`}, after: 3, limit: 10, want: 0},
			{name: "hole without watermark", damage: []string{`DELETE FROM wire_events WHERE stream = $1 AND sequence = 2`}, after: 0, limit: 10, want: -1},
			{name: "lost tail", damage: []string{`DELETE FROM wire_events WHERE stream = $1 AND sequence = 3`}, after: 2, limit: 10, want: -1},
			{name: "full page before lost tail", damage: []string{`DELETE FROM wire_events WHERE stream = $1 AND sequence = 3`}, after: 0, limit: 2, want: 2},
			{name: "head removed", damage: []string{`DELETE FROM wire_events WHERE stream = $1`, `DELETE FROM wire_event_heads WHERE stream = $1`}, after: 3, limit: 10, want: -1},
		}
		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				stream := "gap/" + tc.name
				for _, value := range []string{"one", "two", "three"} {
					if _, err := publish(ctx, db, topic, stream, value); err != nil {
						t.Fatal(err)
					}
				}
				for _, statement := range tc.damage {
					if _, err := db.ExecContext(ctx, statement, stream); err != nil {
						t.Fatal(err)
					}
				}
				got, err := topic.Read(ctx, stream, tc.after, tc.limit)
				if tc.want < 0 {
					if !errors.Is(err, ErrGap) {
						t.Fatalf("Read(after=%d) got (%v, %v), want ErrGap", tc.after, got, err)
					}
					return
				}
				if err != nil || len(got) != tc.want {
					t.Fatalf("Read(after=%d) got (%v, %v), want %d events", tc.after, got, err, tc.want)
				}
			})
		}
	})

	t.Run("payload limit matches stored size", func(t *testing.T) {
		numbers, err := New[[]int](db)
		if err != nil {
			t.Fatal(err)
		}
		// Exactly MaxPayloadBytes-1 encoded bytes, which jsonb would expand.
		large := slices.Repeat([]int{1}, MaxPayloadBytes/2-1)
		if _, err := publish(ctx, db, numbers, "large", large); err != nil {
			t.Fatal(err)
		}
		got, err := numbers.Read(ctx, "large", 0, 1)
		if err != nil || len(got) != 1 || !slices.Equal(got[0].Value, large) {
			t.Fatalf("large read got (%d events, %v), want the published value", len(got), err)
		}
		if _, err := publish(ctx, db, numbers, "large", append(large, 1)); !errors.Is(err, errInvalidInput) {
			t.Fatalf("oversized publish got %v, want invalid input", err)
		}
	})

}

func publish[T any](ctx context.Context, db *sql.DB, topic *Topic[T], stream string, value T) (Event[T], error) {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return Event[T]{}, err
	}
	defer tx.Rollback()
	event, err := topic.Publish(ctx, tx, stream, value)
	if err != nil {
		return Event[T]{}, err
	}
	return event, tx.Commit()
}

func countRows(t *testing.T, ctx context.Context, db *sql.DB, query string, args ...any) int {
	t.Helper()
	var got int
	if err := db.QueryRowContext(ctx, query, args...).Scan(&got); err != nil {
		t.Fatal(err)
	}
	return got
}

func testDatabase(t *testing.T) (context.Context, *sql.DB) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	t.Cleanup(cancel)
	db, err := postgres.Open(ctx, pgtest.DSN(t))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	})
	db.SetMaxOpenConns(8)
	for _, statement := range []string{HeadSchema, EventSchema} {
		if _, err := db.ExecContext(ctx, statement); err != nil {
			t.Fatalf("install pgevent schema: %v", err)
		}
	}
	return ctx, db
}
