package feedcommit

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/monstercameron/GoWebFrameWerks/rpc"
	"github.com/monstercameron/GoWebFrameWire/providers/sql/pgevent"
	"github.com/monstercameron/GoWebFrameWire/providers/sql/pgjob"
)

// Summary identifies a committed post. Deduplicate effects by tenant and
// post ID, including when a worker dies before acknowledging the delivery.
type Summary struct {
	Tenant   string `json:"tenant"`
	FeedID   string `json:"feed_id"`
	PostID   string `json:"post_id"`
	Sequence uint64 `json:"sequence"`
}

type delivery struct {
	Summary
	Parent string `json:"traceparent"`
}

// Hash the stream to fit the queue scope limit even with two 256-byte IDs.
// Publish holds the stream head lock through commit, so a later sequence
// cannot become visible before an earlier one.
func (m Summary) scope() string {
	return fmt.Sprintf("summary/%x", sha256.Sum256([]byte(m.Tenant+"/"+m.FeedID)))
}

func (m Summary) key() string { return fmt.Sprintf("v1/%020d", m.Sequence) }

func (s *Service) enqueueSummary(ctx context.Context, tx *sql.Tx, tenant, feed string, event pgevent.Event[feedEvent]) error {
	parent, ok := rpc.TraceFromContext(ctx)
	if !ok {
		parent = rpc.NewTraceContext()
	}
	d := delivery{
		Summary: Summary{Tenant: tenant, FeedID: feed, PostID: event.Value.PostID, Sequence: event.Sequence},
		Parent:  rpc.FormatTraceparent(parent),
	}
	payload, err := json.Marshal(d)
	if err != nil {
		return fmt.Errorf("feedcommit: encode summary: %w", err)
	}
	return s.jobs.Enqueue(ctx, tx, d.scope(), d.key(), time.Now(), payload)
}

// RunSummaries runs one worker against a dedicated summary queue. Close
// drain to stop polling and finish the current claim, then wait for return.
// Cancel ctx for a hard stop. A canceled claim can be recovered after expiry.
// Wake is an optional enqueue hint. Polling covers missed hints and retries.
// The handler must honor its deadline and use its own service credentials.
func (s *Service) RunSummaries(ctx context.Context, worker string, drain, wake <-chan struct{}, handle func(context.Context, Summary) error) error {
	if s == nil || s.jobs == nil || handle == nil || ctx == nil {
		return errors.New("feedcommit: missing summary worker dependency")
	}
	poll := time.NewTicker(time.Second)
	defer poll.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-drain:
			return nil
		default:
		}
		job, err := s.jobs.ClaimOrdered(ctx, worker, time.Minute)
		if errors.Is(err, sql.ErrNoRows) {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-drain:
				return nil
			case <-poll.C:
			case _, ok := <-wake:
				if !ok {
					wake = nil
				}
			}
			continue
		}
		if err != nil {
			return err
		}
		if err := s.runSummary(ctx, job, handle); err != nil {
			return err
		}
	}
}

func (s *Service) runSummary(ctx context.Context, job pgjob.Job, handle func(context.Context, Summary) error) error {
	var d delivery
	if err := json.Unmarshal(job.Payload, &d); err != nil ||
		!validID(d.Tenant) || !validID(d.FeedID) || !validID(d.PostID) ||
		d.Sequence == 0 || d.scope() != job.Scope || d.key() != job.Key {
		return s.jobs.Fail(ctx, job.Scope, job.Key, job.Generation, pgjob.Stop(errors.New("feedcommit: invalid summary")))
	}
	parent, ok := rpc.ParseTraceparent(d.Parent)
	if !ok || len(d.Parent) != 55 || d.Parent != rpc.FormatTraceparent(parent) {
		return s.jobs.Fail(ctx, job.Scope, job.Key, job.Generation, pgjob.Stop(errors.New("feedcommit: invalid trace parent")))
	}
	// Leave half the lease for delivery and acknowledgement. Each attempt
	// gets a distinct span, even when the previous process was killed.
	attempt, cancel := context.WithTimeout(rpc.WithTraceContext(ctx, parent.ChildSpan()), 30*time.Second)
	defer cancel()
	err := handle(attempt, d.Summary)
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if err != nil {
		return s.jobs.Fail(ctx, job.Scope, job.Key, job.Generation, err)
	}
	return s.jobs.Ack(ctx, job.Scope, job.Key, job.Generation)
}
