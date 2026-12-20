// Package draft provides bounded, typed streaming for staged draft suggestions.
// It does not validate application values, mutate drafts, or publish content.
package draft

import (
	"context"
	"errors"
	"sync"
)

var (
	// ErrInvalidStream reports missing identity, limits, or callbacks.
	ErrInvalidStream = errors.New("draft: invalid stream")
	// ErrBudgetExceeded reports that an event would exceed a configured budget.
	ErrBudgetExceeded = errors.New("draft: stream budget exceeded")
	// ErrConcurrentEmit reports overlapping producer callbacks.
	ErrConcurrentEmit = errors.New("draft: concurrent emit")
	// ErrStreamClosed reports an emission after the producer has returned.
	ErrStreamClosed = errors.New("draft: stream closed")
	// ErrStreamUsed reports an attempt to run a stream more than once.
	ErrStreamUsed = errors.New("draft: stream already run")
)

// errConsumerPanic keeps a run failed when a producer recovers a consumer panic.
var errConsumerPanic = errors.New("draft: consumer did not return")

// Limits bounds accepted events and their caller-reported encoded byte size.
// Both values must be positive. The consumer must still validate the typed
// values and must not trust Bytes as a serialization or security check.
type Limits struct {
	MaxChunks int
	MaxBytes  int64
}

// Event binds one typed value to its run, starting draft revision and sequence.
type Event[T any] struct {
	RunID    string
	Revision uint64
	Sequence uint64
	Bytes    int
	Value    T
}

// Producer synchronously emits typed values and reports their encoded size.
// It must honor ctx, stop when emit returns an error, and return only after its
// work and active callbacks finish. After the first failure, emit delivers
// nothing more and returns that failure. Retained callbacks are safe to call
// later, but every call after Producer returns receives ErrStreamClosed.
type Producer[T any] func(ctx context.Context, emit func(value T, bytes int) error) error

// Stream runs one producer once. Its zero value is invalid. A Stream owns no
// goroutines and never retries, applies, or publishes a suggestion.
type Stream[T any] struct {
	runID    string
	revision uint64
	limits   Limits
	produce  Producer[T]

	mu       sync.Mutex // guards the fields below; never held during callbacks
	started  bool
	closed   bool // the producer is gone, so no delivery may start
	busy     bool // a delivery is in flight
	chunks   int
	bytes    int64
	err      error          // first failure
	inFlight sync.WaitGroup // Add only under mu while closed is false
}

// New constructs a one-shot stream bound to runID and revision.
func New[T any](runID string, revision uint64, limits Limits, produce Producer[T]) (*Stream[T], error) {
	if runID == "" || limits.MaxChunks <= 0 || limits.MaxBytes <= 0 || produce == nil {
		return nil, ErrInvalidStream
	}
	return &Stream[T]{runID: runID, revision: revision, limits: limits, produce: produce}, nil
}

// Run invokes produce and delivers each accepted event synchronously to consume.
// Slow consumers apply backpressure directly to the producer. The first
// producer, consumer, context, emission or budget error terminates the run and
// is returned; no candidate should be considered complete unless this method
// returns nil. Run waits for a delivery in flight before returning or passing on
// a panic. If ctx is already canceled, the producer is not started, but the
// stream still counts as used.
func (s *Stream[T]) Run(ctx context.Context, consume func(Event[T]) error) error {
	if s == nil || ctx == nil || consume == nil || s.produce == nil {
		return ErrInvalidStream
	}
	if !s.start() {
		return ErrStreamUsed
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	emit := func(value T, size int) error {
		sequence, err := s.admit(size, ctx.Err())
		if err != nil {
			return err
		}
		returned := false
		defer func() {
			if !returned { // consume panicked or called runtime.Goexit
				s.finish(errConsumerPanic)
			}
		}()
		err = consume(Event[T]{
			RunID: s.runID, Revision: s.revision, Sequence: sequence,
			Bytes: size, Value: value,
		})
		if err == nil {
			err = ctx.Err()
		}
		returned = true
		return s.finish(err)
	}

	if err := s.runProducer(ctx, emit); err != nil {
		return err
	}
	return ctx.Err()
}

func (s *Stream[T]) start() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.started {
		return false
	}
	s.started = true
	return true
}

// admit reserves budget for one delivery or reports why it may not start.
func (s *Stream[T]) admit(size int, ctxErr error) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	switch {
	case s.closed:
		return 0, ErrStreamClosed
	case s.err != nil:
	case s.busy:
		s.err = ErrConcurrentEmit
	case ctxErr != nil:
		s.err = ctxErr
	case size < 0:
		s.err = ErrInvalidStream
	case s.chunks >= s.limits.MaxChunks || int64(size) > s.limits.MaxBytes-s.bytes:
		s.err = ErrBudgetExceeded
	default:
		s.busy = true
		s.chunks++
		s.bytes += int64(size)
		s.inFlight.Add(1)
		return uint64(s.chunks), nil
	}
	return 0, s.err
}

// finish ends an admitted delivery and returns the run's first failure, if any.
func (s *Stream[T]) finish(err error) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err == nil {
		s.err = err
	}
	s.busy = false
	s.inFlight.Done()
	return s.err
}

// runProducer returns the run's first failure after the producer and any
// delivery in flight have finished, including when the producer panics.
func (s *Stream[T]) runProducer(ctx context.Context, emit func(T, int) error) (failure error) {
	var produceErr error
	defer func() { failure = s.drain(produceErr) }()
	produceErr = s.produce(ctx, emit)
	return
}

// drain closes admission, waits for the delivery in flight and returns the first
// failure. A producer error counts from the moment the producer returns.
func (s *Stream[T]) drain(produceErr error) error {
	s.mu.Lock()
	s.closed = true
	if s.err == nil {
		s.err = produceErr
	}
	s.mu.Unlock()
	s.inFlight.Wait()

	s.mu.Lock()
	defer s.mu.Unlock()
	return s.err
}
