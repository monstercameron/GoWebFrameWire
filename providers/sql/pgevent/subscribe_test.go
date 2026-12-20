package pgevent

import (
	"context"
	"errors"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/monstercameron/GoWebFrameWire/providers/sql/internal/pgtest"
	"github.com/monstercameron/GoWebFrameWire/providers/sql/postgres"
)

type memoryReader[T any] struct {
	mu     sync.Mutex
	events []Event[T]
	reads  int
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
