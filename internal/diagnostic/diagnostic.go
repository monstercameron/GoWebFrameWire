// Package diagnostic provides a bounded asynchronous slog queue for
// best-effort diagnostic records.
package diagnostic

import (
	"context"
	"log/slog"
	"sync"
	"sync/atomic"
)

// Queue owns one worker and a bounded queue of diagnostic records. Records
// rejected because the queue is full or shutdown has started are counted by
// Dropped. A Queue must not be used for mandatory audit events.
type Queue struct {
	mu      sync.Mutex
	jobs    chan job
	closed  bool
	done    chan struct{}
	dropped atomic.Uint64
	errMu   sync.Mutex
	err     error
	logger  *slog.Logger
}

type job struct {
	ctx     context.Context
	handler slog.Handler
	record  slog.Record
}

// New creates a diagnostic queue with capacity queued records. Capacities
// below one are treated as one. A nil logger uses slog.Default. The worker
// processes records in admission order. Each queued record keeps its context
// values, without cancellation, until the sink has handled it.
func New(logger *slog.Logger, capacity int) *Queue {
	if logger == nil {
		logger = slog.Default()
	}
	if capacity < 1 {
		capacity = 1
	}
	q := &Queue{
		jobs: make(chan job, capacity),
		done: make(chan struct{}),
	}
	q.logger = slog.New(&handler{queue: q, sink: logger.Handler()})
	go q.run()
	return q
}

// Logger returns the logger that submits diagnostic records to the queue.
// The wrapped handler preserves the sink's dynamic Enabled behavior.
func (q *Queue) Logger() *slog.Logger { return q.logger }

// Dropped reports records rejected because the queue was full or shutdown
// had started.
func (q *Queue) Dropped() uint64 { return q.dropped.Load() }

// Shutdown stops admission, drains accepted records and waits for the worker.
// If ctx expires first, Shutdown returns its error and the owned worker keeps
// draining; a later Shutdown can wait for completion and retrieve sink errors.
// Calls are repeat-safe, including concurrent calls.
func (q *Queue) Shutdown(ctx context.Context) error {
	q.mu.Lock()
	if !q.closed {
		q.closed = true
		close(q.jobs)
	}
	q.mu.Unlock()

	select {
	case <-q.done:
		q.errMu.Lock()
		defer q.errMu.Unlock()
		return q.err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (q *Queue) run() {
	defer close(q.done)
	for item := range q.jobs {
		if err := item.handler.Handle(context.WithoutCancel(item.ctx), item.record); err != nil {
			q.errMu.Lock()
			// A broken collector must not create an unbounded chain of errors.
			if q.err == nil {
				q.err = err
			}
			q.errMu.Unlock()
		}
	}
}

type handler struct {
	queue *Queue
	sink  slog.Handler
}

func (h *handler) Enabled(ctx context.Context, level slog.Level) bool {
	return h.sink.Enabled(ctx, level)
}

func (h *handler) Handle(ctx context.Context, record slog.Record) error {
	if ctx == nil {
		ctx = context.Background()
	}
	item := job{ctx: ctx, handler: h.sink, record: record.Clone()}
	h.queue.mu.Lock()
	defer h.queue.mu.Unlock()
	if h.queue.closed {
		h.queue.dropped.Add(1)
		return nil
	}
	select {
	case h.queue.jobs <- item:
	default:
		h.queue.dropped.Add(1)
	}
	return nil
}

func (h *handler) WithAttrs(attrs []slog.Attr) slog.Handler {
	return &handler{queue: h.queue, sink: h.sink.WithAttrs(attrs)}
}

func (h *handler) WithGroup(name string) slog.Handler {
	return &handler{queue: h.queue, sink: h.sink.WithGroup(name)}
}

var _ slog.Handler = (*handler)(nil)
