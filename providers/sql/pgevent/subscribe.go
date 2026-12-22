package pgevent

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/monstercameron/GoWebFrameWerks/rpc"
)

const (
	pageSize      = MaxPageSize
	defaultPoll   = time.Second
	listenChannel = "wire_events"
)

// Reader is the minimal durable event read contract required by Subscribe.
// Notifications only prompt another read; the reader remains authoritative.
type Reader[T any] interface {
	Read(ctx context.Context, stream string, after uint64, limit int) ([]Event[T], error)
}

// Subscribe delivers events in sequence order starting just beyond the cursor. A callback error
// stops delivery without advancing past the rejected event. A nil wake channel
// uses polling only; wake signals may be coalesced or lost because every idle
// period ends with a durable read. The caller owns reader and receive.
func Subscribe[T any](ctx context.Context, reader Reader[T], stream string, after uint64, receive func(context.Context, Event[T]) error, wake <-chan struct{}, pollInterval time.Duration) error {
	if ctx == nil || reader == nil || !validStream(stream) || receive == nil {
		return errors.New("pgevent: context, reader, stream, and receiver are required")
	}
	if pollInterval <= 0 {
		pollInterval = defaultPoll
	}

	ticker := time.NewTicker(pollInterval)
	defer ticker.Stop()
	for {
		if err := ctx.Err(); err != nil {
			return err
		}

		page, err := reader.Read(ctx, stream, after, pageSize)
		if err != nil {
			return err
		}
		if len(page) > pageSize {
			return errors.New("pgevent: reader returned more events than requested")
		}
		for _, item := range page {
			if err := ctx.Err(); err != nil {
				return err
			}
			if after == ^uint64(0) || item.Sequence != after+1 {
				return ErrGap
			}
			deliveryCtx := ctx
			if item.Traceparent != "" {
				parent, ok := rpc.ParseTraceparent(item.Traceparent)
				if !ok || rpc.FormatTraceparent(parent) != item.Traceparent {
					return errors.New("pgevent: stored event has an invalid trace parent")
				}
				deliveryCtx = rpc.WithTraceContext(ctx, parent.ChildSpan())
			}
			if err := receive(deliveryCtx, item); err != nil {
				return err
			}
			after = item.Sequence
		}
		if len(page) == pageSize {
			continue
		}

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		case _, ok := <-wake:
			if !ok {
				wake = nil
			}
		}
	}
}

// Listen registers the fixed outbox channel on a dedicated, caller-owned
// pgx connection and starts a cancellable notification waiter. Do not use conn
// for another operation while the waiter is active. The caller must cancel ctx
// to stop the waiter and remains responsible for closing conn. Wake signals are
// coalesced in a one-element channel. The returned error channel reports a
// terminal wait failure; normal cancellation closes both channels without an
// error.
// Listen uses conn until both channels close. Cancel ctx and drain the channels
// before closing conn.
func Listen(ctx context.Context, conn *pgx.Conn) (<-chan struct{}, <-chan error, error) {
	if ctx == nil || conn == nil {
		return nil, nil, errors.New("pgevent: context and PostgreSQL connection are required")
	}
	if _, err := conn.Exec(ctx, "LISTEN "+listenChannel); err != nil {
		return nil, nil, err
	}

	wake := make(chan struct{}, 1)
	errs := make(chan error, 1)
	go func() {
		defer close(wake)
		defer close(errs)
		for {
			_, err := conn.WaitForNotification(ctx)
			if err != nil {
				if ctx.Err() == nil {
					errs <- err
				}
				return
			}
			select {
			case wake <- struct{}{}:
			default:
			}
		}
	}()
	return wake, errs, nil
}
