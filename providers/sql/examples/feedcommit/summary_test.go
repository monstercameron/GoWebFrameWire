package feedcommit

import (
	"bufio"
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/monstercameron/GoWebFrameWerks/rpc"
	"github.com/monstercameron/GoWebFrameWire/providers/sql/internal/pgtest"
	"github.com/monstercameron/GoWebFrameWire/providers/sql/pgjob"
)

// A separate transaction simulates a provider that durably deduplicates
// by business key, independently of the worker's queue acknowledgement.
func recordEffect(ctx context.Context, db *sql.DB, m Summary) error {
	trace, ok := rpc.TraceFromContext(ctx)
	if !ok || trace.TraceState != "" {
		return errors.New("missing span or retained trace state")
	}
	_, err := db.ExecContext(ctx, `INSERT INTO summary_effects (tenant,post_id,trace_id,span_id)
  VALUES ($1,$2,$3,$4) ON CONFLICT (tenant,post_id) DO NOTHING`, m.Tenant, m.PostID, trace.TraceID, trace.SpanID)
	return err
}

func TestSummaryRecovery(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	if childDSN := os.Getenv("WIRE_SUMMARY_CHILD_DSN"); childDSN != "" {
		db := openPool(t, ctx, childDSN)
		s, err := New(db)
		if err != nil {
			t.Fatal(err)
		}
		err = s.RunSummaries(ctx, "first", nil, nil, func(ctx context.Context, m Summary) error {
			if err := recordEffect(ctx, db, m); err != nil {
				return pgjob.Stop(err)
			}
			if _, err := fmt.Fprintln(os.Stdout, "effect committed"); err != nil {
				return err
			}
			<-ctx.Done() // The parent kills this process before Ack.
			return ctx.Err()
		})
		t.Fatalf("child exited before kill: %v", err)
	}
	dsn := pgtest.DSN(t)
	db := openPool(t, ctx, dsn)
	installFeedSchema(t, ctx, db)
	if _, err := db.ExecContext(ctx, `CREATE TABLE summary_effects (
  tenant text, post_id text, trace_id text, span_id text, PRIMARY KEY(tenant,post_id))`); err != nil {
		t.Fatal(err)
	}
	s, err := New(db)
	if err != nil {
		t.Fatal(err)
	}
	parent := rpc.NewTraceContext()
	parent.TraceState = "vendor=private"
	principal, approval, post := prepare(t, ctx, s.grants, s.approvals)
	if _, err := s.Commit(rpc.WithTraceContext(ctx, parent), principal, approval, post); err != nil {
		t.Fatal(err)
	}
	var payload []byte
	if err := db.QueryRowContext(ctx, "SELECT payload FROM wire_jobs").Scan(&payload); err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(payload, []byte("private")) || !bytes.Contains(payload, []byte(rpc.FormatTraceparent(parent))) {
		t.Fatal("summary must contain only identifiers and traceparent")
	}
	killAfterEffect(t, ctx, dsn)
	var firstTrace, firstSpan string
	if err := db.QueryRowContext(ctx, "SELECT trace_id,span_id FROM summary_effects WHERE tenant=$1 AND post_id=$2", principal.Tenant, approval.Key.OperationID).Scan(&firstTrace, &firstSpan); err != nil {
		t.Fatal(err)
	}
	if firstTrace != parent.TraceID || firstSpan == parent.SpanID {
		t.Fatal("first delivery did not derive a child span")
	}
	// Advance only the lease on the test database. No timing race or sleep.
	expire := func() {
		t.Helper()
		r, err := db.ExecContext(ctx, "UPDATE wire_jobs SET lease_until=clock_timestamp()-interval '1 second' WHERE lease_until IS NOT NULL AND completed_at IS NULL")
		if err != nil {
			t.Fatal(err)
		}
		if n, err := r.RowsAffected(); err != nil || n != 1 {
			t.Fatalf("expired %d leases, %v, want one", n, err)
		}
	}
	expire()
	// Cancellation after a reclaimed effect must leave the claim recoverable.
	stopped, stop := context.WithCancel(ctx)
	defer stop()
	var secondSpan string
	err = s.RunSummaries(stopped, "second", nil, nil, func(ctx context.Context, m Summary) error {
		tc, _ := rpc.TraceFromContext(ctx)
		secondSpan = tc.SpanID
		if tc.TraceID != firstTrace || secondSpan == firstSpan || secondSpan == parent.SpanID {
			t.Fatal("invalid retry span")
		}
		if err := recordEffect(ctx, db, m); err != nil {
			t.Fatal(err)
		}
		stop()
		return nil
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("hard stop got %v, want canceled", err)
	}
	expire()
	// Leave another due job so a worker ignoring drain would take it.
	p2, a2, post2 := prepare(t, ctx, s.grants, s.approvals)
	if _, err := s.Commit(ctx, p2, a2, post2); err != nil {
		t.Fatal(err)
	}
	drain := make(chan struct{})
	err = s.RunSummaries(ctx, "third", drain, nil, func(ctx context.Context, m Summary) error {
		if m.Tenant != principal.Tenant || m.FeedID != post.FeedID || m.PostID != approval.Key.OperationID || m.Sequence != 1 {
			t.Fatal("unexpected summary or claim after drain")
		}
		close(drain)
		tc, _ := rpc.TraceFromContext(ctx)
		if tc.TraceID != firstTrace || tc.SpanID == firstSpan || tc.SpanID == secondSpan || tc.SpanID == parent.SpanID {
			t.Fatal("invalid resumed span")
		}
		if err := s.jobs.Ack(ctx, m.scope(), m.key(), 1); !errors.Is(err, pgjob.ErrLeaseLost) {
			t.Fatalf("stale ack got %v", err)
		}
		if _, err := s.jobs.Renew(ctx, m.scope(), m.key(), 2, time.Minute); !errors.Is(err, pgjob.ErrLeaseLost) {
			t.Fatalf("late renewal got %v", err)
		}
		return recordEffect(ctx, db, m)
	})
	if err != nil {
		t.Fatal(err)
	}
	var effects, done, waiting int
	if err := db.QueryRowContext(ctx, `SELECT (SELECT count(*) FROM summary_effects),
  count(*) FILTER (WHERE completed_at IS NOT NULL AND attempts=3),
  count(*) FILTER (WHERE attempts=0) FROM wire_jobs`).Scan(&effects, &done, &waiting); err != nil {
		t.Fatal(err)
	}
	if effects != 1 || done != 1 || waiting != 1 {
		t.Fatalf("effects/done/waiting got %d/%d/%d, want 1/1/1", effects, done, waiting)
	}
}

func killAfterEffect(t *testing.T, ctx context.Context, dsn string) {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	child := exec.CommandContext(ctx, exe, "-test.run=^TestSummaryRecovery$")
	child.Env = append(os.Environ(), "WIRE_SUMMARY_CHILD_DSN="+dsn)
	out, err := child.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := child.Start(); err != nil {
		t.Fatal(err)
	}
	line, readErr := bufio.NewReader(out).ReadString('\n')
	killErr := child.Process.Kill()
	waitErr := child.Wait()
	if readErr != nil || line != "effect committed\n" || killErr != nil || waitErr == nil {
		t.Fatalf("worker failed to reach crash boundary: read %v, kill %v, wait %v", readErr, killErr, waitErr)
	}
}
