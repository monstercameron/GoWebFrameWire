package pgevent

import (
	"context"
	"testing"
	"time"

	"github.com/monstercameron/GoWebFrameWerks/rpc"
	"github.com/monstercameron/GoWebFrameWire/providers/sql/internal/pgtest"
	"github.com/monstercameron/GoWebFrameWire/providers/sql/postgres"
)

func TestTwoReadersRecoverCommittedEventAfterInstanceCrash(t *testing.T) {
	dsn := pgtest.DSN(t)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()

	writer, err := postgres.Open(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Close()
	for _, statement := range []string{HeadSchema, EventSchema} {
		if _, err := writer.ExecContext(ctx, statement); err != nil {
			t.Fatalf("install event schema: %v", err)
		}
	}
	readerA, err := postgres.Open(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	readerB, err := postgres.Open(ctx, dsn)
	if err != nil {
		_ = readerA.Close()
		t.Fatal(err)
	}
	topicA, err := New[string](readerA)
	if err != nil {
		t.Fatal(err)
	}
	topicB, err := New[string](readerB)
	if err != nil {
		t.Fatal(err)
	}
	stream := "gate-d13-recovery"
	trace := rpc.NewTraceContext()
	t.Logf("timeline %s trace_id=%s event=readers-ready", time.Now().UTC().Format(time.RFC3339Nano), trace.TraceID)

	tx, err := writer.BeginTx(rpc.WithTraceContext(ctx, trace), nil)
	if err != nil {
		t.Fatal(err)
	}
	want, err := topicA.Publish(rpc.WithTraceContext(ctx, trace), tx, stream, "one logical commit")
	if err != nil {
		_ = tx.Rollback()
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	committedAt := time.Now().UTC()
	t.Logf("timeline %s trace_id=%s event=commit sequence=%d event_id=%s", committedAt.Format(time.RFC3339Nano), trace.TraceID, want.Sequence, want.ID)

	// Instance A crashes after commit and before it reads the durable event.
	if err := readerA.Close(); err != nil {
		t.Fatal(err)
	}
	t.Logf("timeline %s trace_id=%s event=instance-a-crashed-before-delivery", time.Now().UTC().Format(time.RFC3339Nano), trace.TraceID)

	readOnce := func(label string, topic *Topic[string]) Event[string] {
		t.Helper()
		page, err := topic.Read(ctx, stream, 0, 10)
		if err != nil {
			t.Fatalf("%s catch-up read: %v", label, err)
		}
		if len(page) != 1 || page[0].Sequence != 1 || page[0].ID != want.ID || page[0].Value != want.Value || page[0].Traceparent != rpc.FormatTraceparent(trace) {
			t.Fatalf("%s recovered events = %+v, want exactly committed event %+v", label, page, want)
		}
		t.Logf("timeline %s trace_id=%s event=%s-recovered sequence=%d event_id=%s", time.Now().UTC().Format(time.RFC3339Nano), trace.TraceID, label, page[0].Sequence, page[0].ID)
		return page[0]
	}
	readOnce("reader-b", topicB)

	readerA, err = postgres.Open(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer readerA.Close()
	topicA, err = New[string](readerA)
	if err != nil {
		t.Fatal(err)
	}
	readOnce("reader-a-restarted", topicA)
	for label, topic := range map[string]*Topic[string]{"reader-b": topicB, "reader-a-restarted": topicA} {
		page, err := topic.Read(ctx, stream, 1, 10)
		if err != nil || len(page) != 0 {
			t.Fatalf("%s advanced cursor read = (%+v, %v), want no duplicate", label, page, err)
		}
	}
	t.Logf("timeline %s trace_id=%s event=both-readers-converged elapsed=%s", time.Now().UTC().Format(time.RFC3339Nano), trace.TraceID, time.Since(committedAt))
}
