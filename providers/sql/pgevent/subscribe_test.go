package pgevent

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/monstercameron/GoWebFrameWerks/rpc"
	"github.com/monstercameron/GoWebFrameWire/providers/sql/internal/pgtest"
	"github.com/monstercameron/GoWebFrameWire/providers/sql/postgres"
)

type memoryReader[T any] struct {
	mu     sync.Mutex
	events []Event[T]
	reads  int
}

func TestPostgresPollingReplaysCommittedEventWithAttemptTrace(t *testing.T) {
	dsn := pgtest.DSN(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	writer, err := postgres.Open(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	readerPool, err := postgres.Open(ctx, dsn)
	if err != nil {
		_ = writer.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = readerPool.Close() })
	for _, ddl := range []string{HeadSchema, EventSchema} {
		if _, err := writer.ExecContext(ctx, ddl); err != nil {
			t.Fatal(err)
		}
	}
	topic, err := New[string](readerPool)
	if err != nil {
		t.Fatal(err)
	}
	reader := &readSignalReader[string]{Reader: topic, firstRead: make(chan struct{})}
	parent := rpc.NewTraceContext()
	parent.TraceState = "private=discarded"
	var want Event[string]
	expected := make(chan Event[string], 1)
	callbackStop := errors.New("stop after one delivery")
	first := make(chan rpc.TraceContext, 1)
	firstResult := make(chan error, 1)
	go func() {
		firstResult <- Subscribe(ctx, reader, "poll-after-close", 0, func(callCtx context.Context, event Event[string]) error {
			got, ok := rpc.TraceFromContext(callCtx)
			if !ok {
				return errors.New("delivery has no trace context")
			}
			first <- got
			committed := <-expected
			if event.ID != committed.ID || event.Traceparent != committed.Traceparent || event.Value != "small summary" {
				return errors.New("replayed event does not match committed event")
			}
			return callbackStop
		}, nil, 10*time.Millisecond)
	}()
	select {
	case <-reader.firstRead:
	case <-ctx.Done():
		t.Fatal("subscriber did not perform its initial empty read")
	}
	tx, err := writer.BeginTx(rpc.WithTraceContext(ctx, parent), nil)
	if err != nil {
		t.Fatal(err)
	}
	want, err = topic.Publish(rpc.WithTraceContext(ctx, parent), tx, "poll-after-close", "small summary")
	if err != nil {
		_ = tx.Rollback()
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	listener, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	listenCtx, stopListen := context.WithCancel(ctx)
	wake, listenErrors, err := Listen(listenCtx, listener)
	if err != nil {
		stopListen()
		_ = listener.Close(context.Background())
		t.Fatal(err)
	}
	select {
	case <-wake:
		t.Fatal("LISTEN replayed a notification committed before registration")
	default:
	}
	defer func() {
		stopListen()
		for range wake {
		}
		for err := range listenErrors {
			if err != nil {
				t.Errorf("listener returned error after cancellation: %v", err)
			}
		}
		// Listen owns the connection until both channels close.
		if err := listener.Close(context.Background()); err != nil {
			t.Error(err)
		}
	}()
	if want.Traceparent != rpc.FormatTraceparent(parent) {
		t.Fatalf("stored parent got %q, want traceparent only", want.Traceparent)
	}
	expected <- want
	if err := <-firstResult; !errors.Is(err, callbackStop) {
		t.Fatalf("polling Subscribe got %v, want callback stop", err)
	}
	firstTrace := <-first
	secondTrace := rpc.TraceContext{}
	err = Subscribe(ctx, reader, "poll-after-close", 0, func(callCtx context.Context, event Event[string]) error {
		var ok bool
		secondTrace, ok = rpc.TraceFromContext(callCtx)
		if !ok || event.ID != want.ID || event.Traceparent != want.Traceparent {
			return errors.New("retry changed event identity or omitted its trace")
		}
		return callbackStop
	}, nil, 10*time.Millisecond)
	if !errors.Is(err, callbackStop) {
		t.Fatalf("replay after rejected receive got %v, want callback stop", err)
	}
	if firstTrace.TraceID != parent.TraceID || secondTrace.TraceID != parent.TraceID || firstTrace.SpanID == parent.SpanID || secondTrace.SpanID == parent.SpanID || firstTrace.SpanID == secondTrace.SpanID {
		t.Fatalf("delivery trace attempts got (%+v, %+v), want distinct child spans in originating trace", firstTrace, secondTrace)
	}
}

func TestPostgresSlowSubscriberKeepsOneBoundedPage(t *testing.T) {
	ctx, db := testDatabase(t)
	topic, err := New[string](db)
	if err != nil {
		t.Fatal(err)
	}
	for i := range MaxPageSize + 8 {
		if _, err := publish(ctx, db, topic, "slow-reader", fmt.Sprintf("event-%02d", i)); err != nil {
			t.Fatal(err)
		}
	}
	reader := &boundedReadObserver[string]{reader: topic}
	blocked, release := make(chan struct{}), make(chan struct{})
	result := make(chan error, 1)
	callbackErr := errors.New("slow receiver stopped")
	go func() {
		result <- Subscribe(ctx, reader, "slow-reader", 0, func(_ context.Context, event Event[string]) error {
			if event.Sequence == 1 {
				close(blocked)
				<-release
				return callbackErr
			}
			return nil
		}, nil, time.Hour)
	}()
	<-blocked
	if reader.maxPage != MaxPageSize || reader.calls != 1 {
		close(release)
		t.Fatalf("blocked subscriber reads got max page %d over %d calls, want one page of %d", reader.maxPage, reader.calls, MaxPageSize)
	}
	close(release)
	if err := <-result; !errors.Is(err, callbackErr) {
		t.Fatalf("Subscribe got %v, want callback rejection", err)
	}
}

type boundedReadObserver[T any] struct {
	reader  Reader[T]
	maxPage int
	calls   int
}

func (r *boundedReadObserver[T]) Read(ctx context.Context, stream string, after uint64, limit int) ([]Event[T], error) {
	page, err := r.reader.Read(ctx, stream, after, limit)
	r.calls++
	if len(page) > r.maxPage {
		r.maxPage = len(page)
	}
	return page, err
}

func (r *memoryReader[T]) Read(_ context.Context, _ string, after uint64, limit int) ([]Event[T], error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.reads++
	page := make([]Event[T], 0, limit)
	for _, item := range r.events {
		if item.Sequence > after {
			page = append(page, item)
			if len(page) == limit {
				break
			}
		}
	}
	return page, nil
}

func (r *memoryReader[T]) append(item Event[T]) {
	r.mu.Lock()
	r.events = append(r.events, item)
	r.mu.Unlock()
}

type readSignalReader[T any] struct {
	Reader[T]
	firstRead  chan struct{}
	signalOnce sync.Once
}

func (r *readSignalReader[T]) Read(ctx context.Context, stream string, after uint64, limit int) ([]Event[T], error) {
	page, err := r.Reader.Read(ctx, stream, after, limit)
	r.signalOnce.Do(func() { close(r.firstRead) })
	return page, err
}

func TestSubscribeRejectsSequenceGap(t *testing.T) {
	reader := &memoryReader[string]{events: []Event[string]{{ID: "two", Sequence: 2, Value: "second"}}}
	called := false
	err := Subscribe(t.Context(), reader, "posts", 0, func(context.Context, Event[string]) error {
		called = true
		return nil
	}, nil, time.Second)
	if !errors.Is(err, ErrGap) {
		t.Fatalf("got error %v, want ErrGap", err)
	}
	if called {
		t.Fatal("receiver was called for an event after a sequence gap")
	}
}

func TestSubscribeLivePostgresListen(t *testing.T) {
	dsn := pgtest.DSN(t)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	db, err := postgres.Open(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	})
	for _, statement := range []string{HeadSchema, EventSchema} {
		if _, err := db.ExecContext(ctx, statement); err != nil {
			t.Fatalf("install pgevent schema: %v", err)
		}
	}
	topic, err := New[string](db)
	if err != nil {
		t.Fatal(err)
	}
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := conn.Close(context.Background()); err != nil {
			t.Error(err)
		}
	})
	wake, listenErrs, err := Listen(ctx, conn)
	if err != nil {
		t.Fatal(err)
	}

	const stream = "live-listen"
	reader := &readSignalReader[string]{Reader: topic, firstRead: make(chan struct{})}
	received := make(chan Event[string], 1)
	result := make(chan error, 1)
	callbacks := 0
	go func() {
		result <- Subscribe(ctx, reader, stream, 0, func(ctx context.Context, event Event[string]) error {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			callbacks++
			received <- event
			return nil
		}, wake, time.Hour)
	}()
	select {
	case <-reader.firstRead:
	case err := <-listenErrs:
		t.Fatalf("LISTEN waiter failed before initial read: %v", err)
	case <-ctx.Done():
		t.Fatal("context ended before subscription's initial read")
	}

	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	want, err := topic.Publish(ctx, tx, stream, "committed")
	if err != nil {
		_ = tx.Rollback()
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	select {
	case got := <-received:
		if got != want {
			t.Fatalf("got event %+v, want durable committed event %+v", got, want)
		}
	case err := <-listenErrs:
		t.Fatalf("LISTEN waiter failed before delivery: %v", err)
	case <-ctx.Done():
		t.Fatal("context ended before committed event delivery")
	}

	cancel()
	if err := <-result; !errors.Is(err, context.Canceled) {
		t.Fatalf("Subscribe returned %v, want context canceled", err)
	}
	if callbacks != 1 {
		t.Fatalf("got %d callbacks, want one before cancellation", callbacks)
	}
	for range wake {
	}
	for err := range listenErrs {
		if err != nil {
			t.Errorf("LISTEN waiter returned error after cancellation: %v", err)
		}
	}
	select {
	case got := <-received:
		t.Errorf("got callback after Subscribe completed: %+v", got)
	default:
	}
}

func TestSubscribePollsForCommittedEvents(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		reader := &memoryReader[string]{}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		received := make(chan Event[string], 1)
		result := make(chan error, 1)
		go func() {
			result <- Subscribe(ctx, reader, "posts", 0, func(_ context.Context, item Event[string]) error {
				received <- item
				return nil
			}, nil, time.Second)
		}()

		synctest.Wait()
		reader.append(Event[string]{ID: "one", Sequence: 1, Value: "hello"})
		synctest.Sleep(time.Second)
		synctest.Wait()
		if got := <-received; got.Sequence != 1 || got.Value != "hello" {
			t.Fatalf("got event %+v, want sequence 1 with hello", got)
		}
		cancel()
		synctest.Wait()
		if err := <-result; !errors.Is(err, context.Canceled) {
			t.Fatalf("got error %v, want context canceled", err)
		}
	})
}

func TestSubscribeDoesNotAdvanceAfterCallbackFailure(t *testing.T) {
	reader := &memoryReader[string]{events: []Event[string]{{ID: "one", Sequence: 1, Value: "hello"}}}
	wantErr := errors.New("receiver rejected event")
	err := Subscribe(t.Context(), reader, "posts", 0, func(context.Context, Event[string]) error {
		return wantErr
	}, nil, time.Second)
	if !errors.Is(err, wantErr) {
		t.Fatalf("got error %v, want receiver failure", err)
	}

	var got Event[string]
	err = Subscribe(t.Context(), reader, "posts", 0, func(_ context.Context, item Event[string]) error {
		got = item
		return errors.New("stop after replay")
	}, nil, time.Second)
	if got.Sequence != 1 {
		t.Fatalf("got sequence %d, want rejected event sequence 1 to remain readable", got.Sequence)
	}
	if err == nil {
		t.Fatal("got nil error, want receiver failure")
	}
}

func TestSubscribeStopsOnCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		result := make(chan error, 1)
		go func() {
			result <- Subscribe(ctx, &memoryReader[string]{}, "posts", 0, func(context.Context, Event[string]) error {
				t.Error("receiver called without an event")
				return nil
			}, nil, time.Hour)
		}()
		synctest.Wait()
		cancel()
		synctest.Wait()
		if err := <-result; !errors.Is(err, context.Canceled) {
			t.Fatalf("got error %v, want context canceled", err)
		}
	})
}

func TestSubscribePollsAfterWakeChannelCloses(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		reader := &memoryReader[string]{}
		wake := make(chan struct{})
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		received := make(chan Event[string], 1)
		result := make(chan error, 1)
		go func() {
			result <- Subscribe(ctx, reader, "posts", 0, func(_ context.Context, item Event[string]) error {
				received <- item
				return nil
			}, wake, time.Second)
		}()

		synctest.Wait()
		close(wake)
		reader.append(Event[string]{ID: "one", Sequence: 1, Value: "caught up"})
		synctest.Sleep(time.Second)
		synctest.Wait()
		if got := <-received; got.Sequence != 1 || got.Value != "caught up" {
			t.Fatalf("got event %+v, want sequence 1 with caught up", got)
		}
		cancel()
		synctest.Wait()
		if err := <-result; !errors.Is(err, context.Canceled) {
			t.Fatalf("got error %v, want context canceled", err)
		}
	})
}
