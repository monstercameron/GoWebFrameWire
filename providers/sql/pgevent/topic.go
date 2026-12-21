// Package pgevent stores ordered events in PostgreSQL for bounded replay.
package pgevent

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"
	"unicode/utf8"

	"github.com/monstercameron/GoWebFrameWerks/rpc"
)

// HeadSchema creates the per-stream sequence and retention watermark table. It
// is one statement for the operator to run before EventSchema. The table is
// unqualified, so the connection's search_path selects its schema; migrations
// and every pool or transaction used with a Topic must resolve the same one.
//
// Retention deletes events and advances oldest_sequence past them in one
// transaction that updates the head row first. Never delete a head row: that
// restarts its sequence and can hide later events from an old cursor.
const HeadSchema = `CREATE TABLE wire_event_heads (
	stream text PRIMARY KEY CHECK (octet_length(stream) BETWEEN 1 AND 1024),
	sequence bigint NOT NULL CHECK (sequence >= 0),
	oldest_sequence bigint NOT NULL DEFAULT 1 CHECK (oldest_sequence >= 1 AND oldest_sequence - 1 <= sequence)
)`

// EventSchema creates the durable event table. It is one statement and requires
// HeadSchema. The payload is json rather than jsonb so that its stored size is
// exactly the encoded size Publish checked against MaxPayloadBytes.
const EventSchema = `CREATE TABLE wire_events (
	id text PRIMARY KEY,
	stream text NOT NULL REFERENCES wire_event_heads (stream),
	sequence bigint NOT NULL CHECK (sequence > 0),
	traceparent text NOT NULL DEFAULT '' CHECK (traceparent = '' OR octet_length(traceparent) = 55),
	payload json NOT NULL CHECK (octet_length(payload::text) <= 1048576),
	UNIQUE (stream, sequence)
)`

// MaxPayloadBytes bounds the JSON payload stored for one event.
const MaxPayloadBytes = 1 << 20

// MaxPageSize limits one replay page to 32 MiB of encoded payload at most.
// Applications must also bound decoded values and concurrent readers.
const MaxPageSize = 32

// ErrGap reports that replay cannot continue without loss from the supplied
// cursor: an event after it is no longer stored, or the cursor is ahead of the
// stream head. The caller must recover from an authorized snapshot.
var ErrGap = errors.New("pgevent: replay cursor is outside retention")

var errInvalidInput = errors.New("pgevent: invalid topic input")

// Event is one durable event and its stream-local sequence.
type Event[T any] struct {
	ID          string
	Sequence    uint64
	Traceparent string
	Value       T
}

// Topic appends events transactionally and reads bounded replay pages. It is
// safe for concurrent use. It borrows the supplied pool; the caller owns and closes it.
type Topic[T any] struct {
	db *sql.DB
}

// New returns a topic backed by pool. It does not install or migrate schema.
func New[T any](pool *sql.DB) (*Topic[T], error) {
	if pool == nil {
		return nil, fmt.Errorf("pgevent: database pool is required: %w", errInvalidInput)
	}
	return &Topic[T]{db: pool}, nil
}

// Publish appends value with the next stream sequence inside tx. The caller
// owns tx: the event, its sequence and the wake-up notification become visible
// only if tx commits, and a rollback discards all three. The returned event is
// therefore provisional until commit. The durable row is authoritative; the
// notification is an empty hint.
//
// The stream head stays locked until tx ends, which orders writers of one
// stream. A transaction publishing to several streams must do so in ascending
// stream order, after locking its own rows, to avoid deadlocks. Under
// repeatable read or serializable isolation, concurrent writers can fail with a
// serialization error that the caller may handle by retrying the transaction.
// Roll tx back after any error.
func (t *Topic[T]) Publish(ctx context.Context, tx *sql.Tx, stream string, value T) (Event[T], error) {
	if t == nil || tx == nil || !validStream(stream) {
		return Event[T]{}, fmt.Errorf("pgevent: topic, transaction, and stream are required: %w", errInvalidInput)
	}
	payload, err := json.Marshal(value)
	if err != nil {
		return Event[T]{}, fmt.Errorf("pgevent: encode event: %w", err)
	}
	if len(payload) > MaxPayloadBytes {
		return Event[T]{}, fmt.Errorf("pgevent: event payload exceeds %d bytes: %w", MaxPayloadBytes, errInvalidInput)
	}
	id, err := eventID()
	if err != nil {
		return Event[T]{}, fmt.Errorf("pgevent: generate event ID: %w", err)
	}
	traceparent := ""
	if trace, ok := rpc.TraceFromContext(ctx); ok {
		traceparent = rpc.FormatTraceparent(trace)
	}
	// One statement, so the head can never advance without its event, even if
	// ctx is canceled between round trips and the caller still commits.
	var sequence int64
	var notified string
	err = tx.QueryRowContext(ctx, `
		WITH head AS (
			INSERT INTO wire_event_heads AS h (stream, sequence, oldest_sequence)
			VALUES ($1::text, 1, 1)
			ON CONFLICT (stream) DO UPDATE SET sequence = h.sequence + 1
			WHERE h.sequence < 9223372036854775807
			RETURNING sequence
		), event AS (
			INSERT INTO wire_events (id, stream, sequence, traceparent, payload)
			SELECT $2::text, $1::text, sequence, $3::text, $4::json FROM head
			RETURNING sequence
		)
		SELECT sequence, pg_notify($5::text, '')::text FROM event`,
		stream, id, traceparent, string(payload), listenChannel).Scan(&sequence, &notified)
	if errors.Is(err, sql.ErrNoRows) {
		return Event[T]{}, fmt.Errorf("pgevent: stream sequence exhausted: %w", errInvalidInput)
	}
	if err != nil {
		return Event[T]{}, fmt.Errorf("pgevent: append event: %w", err)
	}
	return Event[T]{ID: id, Sequence: uint64(sequence), Traceparent: traceparent, Value: value}, nil
}

// Snapshot pairs an application-authorized snapshot with the stream head from
// the same caller-owned repeatable-read transaction. Resume after Watermark;
// later commits remain available to Read. The authorizer runs before the
// snapshot callback, and neither callback may commit tx.
func (t *Topic[T]) Snapshot(ctx context.Context, tx *sql.Tx, stream string, authorize func(context.Context, *sql.Tx) error, read func(context.Context, *sql.Tx) (T, error)) (value T, watermark uint64, err error) {
	if ctx == nil || t == nil || tx == nil || !validStream(stream) || authorize == nil || read == nil {
		return value, 0, fmt.Errorf("pgevent: topic, transaction, stream, authorizer, and snapshot reader are required: %w", errInvalidInput)
	}
	if err := authorize(ctx, tx); err != nil {
		return value, 0, err
	}
	watermark, err = t.Head(ctx, tx, stream)
	if err != nil {
		return value, 0, err
	}
	value, err = read(ctx, tx)
	if err != nil {
		return value, 0, err
	}
	return value, watermark, nil
}

// Head returns the stream's latest sequence as seen by tx, or zero for a stream
// that has never been published. Use it as a replay watermark: read every head
// and the matching snapshot in one repeatable read transaction, so that no
// event falls between the snapshot and the cursor. The caller owns tx.
func (t *Topic[T]) Head(ctx context.Context, tx *sql.Tx, stream string) (uint64, error) {
	if t == nil || tx == nil || !validStream(stream) {
		return 0, fmt.Errorf("pgevent: topic, transaction, and stream are required: %w", errInvalidInput)
	}
	var head int64
	err := tx.QueryRowContext(ctx, `SELECT sequence FROM wire_event_heads WHERE stream = $1`, stream).Scan(&head)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, nil
	}
	if err != nil {
		return 0, fmt.Errorf("pgevent: read stream head: %w", err)
	}
	if head < 0 {
		return 0, errors.New("pgevent: stored stream watermark is invalid")
	}
	return uint64(head), nil
}

// Read returns up to limit events that directly and contiguously follow the
// stream cursor. It returns ErrGap rather than skip an expired or missing event,
// and for a cursor ahead of the stream head.
func (t *Topic[T]) Read(ctx context.Context, stream string, after uint64, limit int) ([]Event[T], error) {
	if t == nil || t.db == nil || !validStream(stream) || limit < 1 || limit > MaxPageSize || after > math.MaxInt64 {
		return nil, fmt.Errorf("pgevent: topic, stream, cursor, or page limit is invalid: %w", errInvalidInput)
	}
	tx, err := t.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return nil, fmt.Errorf("pgevent: begin replay read: %w", err)
	}
	defer tx.Rollback() // Rollback is intentionally ignored after read completion.
	var head, oldest int64
	err = tx.QueryRowContext(ctx, `
		SELECT sequence, oldest_sequence FROM wire_event_heads WHERE stream = $1`, stream).Scan(&head, &oldest)
	if errors.Is(err, sql.ErrNoRows) {
		if after > 0 {
			return nil, ErrGap
		}
		return []Event[T]{}, nil
	}
	if err != nil {
		return nil, fmt.Errorf("pgevent: read stream head: %w", err)
	}
	if oldest < 1 || head < 0 {
		return nil, errors.New("pgevent: stored stream watermark is invalid")
	}
	if after < uint64(oldest-1) || after > uint64(head) {
		return nil, ErrGap
	}
	rows, err := tx.QueryContext(ctx, `
		SELECT id, sequence, traceparent, payload FROM wire_events
		WHERE stream = $1 AND sequence > $2
		ORDER BY sequence LIMIT $3`, stream, int64(after), limit)
	if err != nil {
		return nil, fmt.Errorf("pgevent: query replay page: %w", err)
	}
	defer rows.Close()
	events := make([]Event[T], 0, limit)
	last := after
	for rows.Next() {
		var event Event[T]
		var sequence int64
		var payload []byte
		if err := rows.Scan(&event.ID, &sequence, &event.Traceparent, &payload); err != nil {
			return nil, fmt.Errorf("pgevent: scan replay event: %w", err)
		}
		if sequence < 1 || len(payload) > MaxPayloadBytes {
			return nil, errors.New("pgevent: stored event violates schema limits")
		}
		if uint64(sequence) != last+1 {
			return nil, ErrGap
		}
		last = uint64(sequence)
		if err := json.Unmarshal(payload, &event.Value); err != nil {
			return nil, fmt.Errorf("pgevent: decode replay event: %w", err)
		}
		event.Sequence = uint64(sequence)
		events = append(events, event)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("pgevent: iterate replay page: %w", err)
	}
	// A short page must reach the head seen by the same snapshot.
	if len(events) < limit && last != uint64(head) {
		return nil, ErrGap
	}
	return events, nil
}

func validStream(stream string) bool {
	return len(stream) > 0 && len(stream) <= 1024 && utf8.ValidString(stream) && !strings.ContainsRune(stream, 0)
}

func eventID() (string, error) {
	var id [16]byte
	if _, err := rand.Read(id[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(id[:]), nil
}
