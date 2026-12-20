package pgevent

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
)

// Prune removes at most limit events from the beginning of stream through the
// inclusive sequence through. It advances the replay watermark in the same
// transaction as deletion. The caller owns tx and must roll it back after an
// error. The stream head is locked before inspecting or changing retained
// events, serializing pruning with publishers and other pruners.
//
// Prune refuses to cross a missing event. A caller can use Read's ErrGap to
// trigger snapshot recovery after a successful prune.
func (t *Topic[T]) Prune(ctx context.Context, tx *sql.Tx, stream string, through uint64, limit int) (int, error) {
	if t == nil || tx == nil || !validStream(stream) || through > math.MaxInt64 || limit < 1 || limit > MaxPageSize {
		return 0, fmt.Errorf("pgevent: topic, transaction, stream, sequence, or page limit is invalid: %w", errInvalidInput)
	}

	var head, oldest int64
	err := tx.QueryRowContext(ctx, `
		SELECT sequence, oldest_sequence FROM wire_event_heads
		WHERE stream = $1 FOR UPDATE`, stream).Scan(&head, &oldest)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, nil
	}
	if err != nil {
		return 0, fmt.Errorf("pgevent: lock stream head for pruning: %w", err)
	}
	if head < 0 || oldest < 1 || oldest-1 > head {
		return 0, errors.New("pgevent: stored stream watermark is invalid")
	}
	if through < uint64(oldest) || oldest-1 == head {
		return 0, nil
	}

	// The unique (stream, sequence) constraint means a complete inclusive
	// interval has exactly want rows. Check it before deleting anything.
	want := min(int64(limit), min(int64(through), head)-oldest+1)
	last := oldest + (want - 1)
	if last == math.MaxInt64 {
		return 0, errors.New("pgevent: retention watermark exhausted")
	}
	var count int64
	err = tx.QueryRowContext(ctx, `SELECT count(*) FROM wire_events
		WHERE stream = $1 AND sequence BETWEEN $2 AND $3`, stream, oldest, last).Scan(&count)
	if err != nil {
		return 0, fmt.Errorf("pgevent: inspect event prefix for pruning: %w", err)
	}
	if count != want {
		return 0, fmt.Errorf("pgevent: event prefix contains a hole: %w", ErrGap)
	}

	result, err := tx.ExecContext(ctx, `
		DELETE FROM wire_events
		WHERE stream = $1 AND sequence >= $2 AND sequence <= $3`, stream, oldest, last)
	if err != nil {
		return 0, fmt.Errorf("pgevent: delete retained event prefix: %w", err)
	}
	deleted, err := result.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("pgevent: count deleted events: %w", err)
	}
	if deleted != want {
		return 0, fmt.Errorf("pgevent: event prefix changed while pruning: %w", ErrGap)
	}

	result, err = tx.ExecContext(ctx, `
		UPDATE wire_event_heads SET oldest_sequence = $2
		WHERE stream = $1 AND oldest_sequence = $3`, stream, last+1, oldest)
	if err != nil {
		return 0, fmt.Errorf("pgevent: advance stream retention watermark: %w", err)
	}
	updated, err := result.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("pgevent: confirm stream retention watermark: %w", err)
	}
	if updated != 1 {
		return 0, errors.New("pgevent: stream retention watermark changed while pruning")
	}
	return int(deleted), nil
}
