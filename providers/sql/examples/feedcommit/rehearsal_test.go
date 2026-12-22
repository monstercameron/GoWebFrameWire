package feedcommit

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/monstercameron/GoWebFrameWerks/rpc"
	"github.com/monstercameron/GoWebFrameWire/cache"
	"github.com/monstercameron/GoWebFrameWire/identity"
	sqlstore "github.com/monstercameron/GoWebFrameWire/providers/sql"
	"github.com/monstercameron/GoWebFrameWire/providers/sql/internal/pgtest"
	"github.com/monstercameron/GoWebFrameWire/providers/sql/migrate"
	"github.com/monstercameron/GoWebFrameWire/providers/sql/pgapproval"
	"github.com/monstercameron/GoWebFrameWire/providers/sql/pgcache"
	"github.com/monstercameron/GoWebFrameWire/providers/sql/pgevent"
	"github.com/monstercameron/GoWebFrameWire/providers/sql/pggrant"
	"github.com/monstercameron/GoWebFrameWire/providers/sql/pgjob"
	"github.com/monstercameron/GoWebFrameWire/providers/sql/pgquota"
	"github.com/monstercameron/GoWebFrameWire/providers/sql/pgreplay"
)

// feedRehearsalUpgradeFrom is the earlier release, through the replay schema,
// that the upgrade path installs before the current migration list.
const feedRehearsalUpgradeFrom = 5

const (
	feedPostsSchema = `CREATE TABLE feed_posts (
		tenant text NOT NULL, feed_id text NOT NULL, post_id text NOT NULL,
		body bytea NOT NULL, traceparent text NOT NULL, PRIMARY KEY (tenant, post_id))`
	feedSummariesSchema = `CREATE TABLE feed_summaries (
		tenant text NOT NULL, post_id text NOT NULL, PRIMARY KEY (tenant, post_id))`
	feedConsumerAcksSchema = `CREATE TABLE feed_consumer_acks (
		consumer text PRIMARY KEY, sequence bigint NOT NULL CHECK (sequence >= 0))`
)

var rehearsalTables = []string{
	"wire_schema_migrations", "wire_event_heads", "wire_events", "wire_grants", "wire_approvals",
	"wire_replay", "wire_jobs", "wire_quotas", "feed_posts", "feed_summaries", "feed_consumer_acks",
}

// rehearsalSteps is the complete migration history for every schema object the
// rehearsal uses. Each step carries exactly one statement.
func rehearsalSteps() []migrate.Step {
	statements := []struct{ name, sql string }{
		{"create_event_heads", pgevent.HeadSchema},
		{"create_events", pgevent.EventSchema},
		{"create_grants", pggrant.Schema},
		{"create_approvals", pgapproval.Schema},
		{"create_replay", pgreplay.Schema},
		{"create_jobs", pgjob.Schema},
		{"create_jobs_due_index", pgjob.DueIndex},
		{"create_quotas", pgquota.Schema},
		{"create_quotas_expiry_index", pgquota.ExpiryIndex},
		{"create_feed_posts", feedPostsSchema},
		{"create_feed_summaries", feedSummariesSchema},
		{"create_feed_consumer_acks", feedConsumerAcksSchema},
	}
	steps := make([]migrate.Step, len(statements))
	for i, s := range statements {
		steps[i] = migrate.Step{Version: i + 1, Name: s.name, SQL: s.sql}
	}
	return steps
}

// TestFeedRehearsalOneCommitAcrossInstances ties every D13 effect to one
// logical post committed on instance A and observed by instance B. Both
// instances use separate PostgreSQL pools on one isolated schema.
func TestFeedRehearsalOneCommitAcrossInstances(t *testing.T) {
	if os.Getenv("WIRE_POSTGRES_DSN") == "" {
		t.Skip("WIRE_POSTGRES_DSN is not set")
	}
	t.Run("fresh install", func(t *testing.T) { rehearseFeedCommit(t, false) })
	t.Run("upgrade from earlier release", func(t *testing.T) { rehearseFeedCommit(t, true) })
}

func rehearseFeedCommit(t *testing.T, upgrade bool) {
	dsn := pgtest.DSN(t)
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()

	migrator := openPool(t, ctx, dsn)
	installRehearsalSchema(t, ctx, migrator, rehearsalSteps(), upgrade)

	poolA := openPool(t, ctx, dsn)
	poolA.SetMaxOpenConns(4)
	poolB := openPool(t, ctx, dsn)
	poolB.SetMaxOpenConns(8)
	svcA, err := New(poolA)
	if err != nil {
		t.Fatal(err)
	}
	svcB, err := New(poolB)
	if err != nil {
		t.Fatal(err)
	}
	grantsA, err := pggrant.New(poolA)
	if err != nil {
		t.Fatal(err)
	}
	approvalsA, err := pgapproval.New(poolA)
	if err != nil {
		t.Fatal(err)
	}
	principal, approval, post := prepare(t, ctx, grantsA, approvalsA)
	r := &rehearsal{
		t: t, ctx: ctx, dsn: dsn, principal: principal, approval: approval, post: post,
		opID: approval.Key.OperationID, trace: rpc.NewTraceContext(),
		stream: principal.Tenant + "/" + post.FeedID,
		poolA:  poolA, poolB: poolB, svcA: svcA, svcB: svcB,
	}
	r.tl("setup", "operation=%s stream=%s", r.opID, r.stream)
	r.commitCtx = rpc.WithTraceContext(ctx, r.trace)
	r.listKey = cache.Key{Scope: r.stream, Name: "list"}
	r.summaryKey = cache.Key{Scope: r.stream, Name: "summary"}
	r.recentKey = cache.Key{Scope: r.stream, Name: "recent"}

	r.rollbackAttempt()
	r.warmReplicaB()
	r.commitOnA()
	r.recoverCacheOnB()
	r.replayOnB()
	r.readersCrashAndRecover()
	r.jobCrashAndFence()
	r.revokeStopsDelivery()
	r.sharedQuota()
	r.tl("done", "all seven guarantees checked")
}

func installRehearsalSchema(t *testing.T, ctx context.Context, pool *sql.DB, steps []migrate.Step, upgrade bool) {
	t.Helper()
	if upgrade {
		if err := migrate.Apply(ctx, pool, sqlstore.PostgreSQL, steps[:feedRehearsalUpgradeFrom]); err != nil {
			t.Fatalf("install earlier release v%d: %v", feedRehearsalUpgradeFrom, err)
		}
		legacy, err := pgevent.New[string](pool)
		if err != nil {
			t.Fatal(err)
		}
		tx, err := pool.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := legacy.Publish(ctx, tx, "legacy/feed", "written-by-earlier-release"); err != nil {
			_ = tx.Rollback()
			t.Fatalf("write pre-upgrade event: %v", err)
		}
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
	}
	if err := applyWhenFree(t, ctx, pool, steps); err != nil {
		t.Fatalf("apply migrations: %v", err)
	}
	if err := applyWhenFree(t, ctx, pool, steps); err != nil {
		t.Fatalf("repeat applied migrations: %v", err)
	}
	var applied int
	if err := pool.QueryRowContext(ctx, `SELECT count(*) FROM wire_schema_migrations WHERE NOT dirty`).Scan(&applied); err != nil {
		t.Fatal(err)
	}
	if applied != len(steps) {
		t.Fatalf("ledger has %d clean migrations, want %d", applied, len(steps))
	}
	for _, table := range rehearsalTables {
		var n int
		if err := pool.QueryRowContext(ctx, `SELECT count(*) FROM pg_tables WHERE schemaname = current_schema() AND tablename = $1`, table).Scan(&n); err != nil {
			t.Fatal(err)
		}
		if n != 1 {
			t.Fatalf("schema object table %s missing after migrations", table)
		}
	}
	for _, index := range []string{"wire_jobs_due", "wire_quotas_expiry"} {
		var n int
		if err := pool.QueryRowContext(ctx, `SELECT count(*) FROM pg_indexes WHERE schemaname = current_schema() AND indexname = $1`, index).Scan(&n); err != nil {
			t.Fatal(err)
		}
		if n != 1 {
			t.Fatalf("schema object index %s missing after migrations", index)
		}
	}
	if upgrade {
		page, err := pgevent.New[string](pool)
		if err != nil {
			t.Fatal(err)
		}
		events, err := page.Read(ctx, "legacy/feed", 0, 10)
		if err != nil || len(events) != 1 || events[0].Value != "written-by-earlier-release" {
			t.Fatalf("pre-upgrade event after upgrade = (%+v, %v), want one retained event", events, err)
		}
	}
	t.Logf("migrations: %d steps installed (upgrade=%t), ledger clean, repeat run no-op", len(steps), upgrade)
}

// applyWhenFree runs the migration runner. The PostgreSQL advisory lock that
// serializes runners is database-wide, so a concurrent runner in another test
// package can report ErrBusy. Retry only that error, within a bounded window.
func applyWhenFree(t *testing.T, ctx context.Context, pool *sql.DB, steps []migrate.Step) error {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for {
		err := migrate.Apply(ctx, pool, sqlstore.PostgreSQL, steps)
		if !errors.Is(err, sqlstore.ErrBusy) || time.Now().After(deadline) {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(50 * time.Millisecond):
		}
	}
}

// rehearsal carries the fixtures of one run. Its pools and services are owned
// by the test and closed through t.Cleanup or an explicit crash.
type rehearsal struct {
	t          *testing.T
	ctx        context.Context
	dsn        string
	principal  identity.Principal
	approval   pgapproval.Approval
	post       Post
	opID       string
	trace      rpc.TraceContext
	commitCtx  context.Context
	stream     string
	listKey    cache.Key
	summaryKey cache.Key
	recentKey  cache.Key

	poolA, poolB *sql.DB
	svcA, svcB   *Service
	invA         *pgevent.Topic[pgcache.Invalidation]
	invB         *pgevent.Topic[pgcache.Invalidation]
	cacheB       *pgcache.Cache[string]

	committed    pgevent.Event[feedEvent]
	committedAt  time.Time
	staleRead    chan struct{}
	staleRelease chan struct{}
	staleDone    chan error
}

// tl writes one crash-timeline line with a UTC timestamp and the commit trace.
func (r *rehearsal) tl(event, format string, args ...any) {
	r.t.Helper()
	r.t.Logf("timeline %s trace=%s event=%s %s", time.Now().UTC().Format(time.RFC3339Nano), r.trace.TraceID, event, fmt.Sprintf(format, args...))
}

// effects counts the four durable records of the operation.
type effects struct{ posts, events, jobs, replays int }

func (r *rehearsal) count(pool *sql.DB) effects {
	r.t.Helper()
	var got effects
	key := r.approval.Key.Digest()
	queries := []struct {
		dst  *int
		sql  string
		args []any
	}{
		{&got.posts, `SELECT count(*) FROM feed_posts WHERE tenant = $1 AND post_id = $2`, []any{r.principal.Tenant, r.opID}},
		{&got.events, `SELECT count(*) FROM wire_events WHERE stream = $1`, []any{r.stream}},
		{&got.jobs, `SELECT count(*) FROM wire_jobs WHERE scope = $1`, []any{Summary{Tenant: r.principal.Tenant, FeedID: r.post.FeedID}.scope()}},
		{&got.replays, `SELECT count(*) FROM wire_replay WHERE key_digest = $1`, []any{key[:]}},
	}
	for _, q := range queries {
		if err := pool.QueryRowContext(r.ctx, q.sql, q.args...).Scan(q.dst); err != nil {
			r.t.Fatalf("count feed effects: %v", err)
		}
	}
	return got
}

// rehearsalCommit is the composed write under test. It performs the same
// steps as Service.Commit (replay claim, grant lock, approval consume, post,
// event, summary job, replay result) and also appends the cache invalidations
// for keys in the same transaction. Service.Commit publishes no invalidations,
// so a deployment composing it must add that step itself.
func (r *rehearsal) rehearsalCommit(ctx context.Context, pool *sql.DB, svc *Service, principal identity.Principal, approval pgapproval.Approval, post Post, keys []cache.Key) (pgevent.Event[feedEvent], error) {
	var zero pgevent.Event[feedEvent]
	input, err := canonicalPost(post)
	if err != nil {
		return zero, err
	}
	tx, err := pool.BeginTx(ctx, nil)
	if err != nil {
		return zero, err
	}
	defer func() { _ = tx.Rollback() }()
	outcome, err := pgreplay.New(tx).Claim(ctx, approval.Key, rpc.ReplayDigest(input), time.Now().Add(time.Hour))
	if err != nil {
		return zero, err
	}
	if outcome.State != rpc.ReplayAcquired {
		return zero, fmt.Errorf("replay state %d before fresh commit", outcome.State)
	}
	if err := pggrant.Lock(ctx, tx, principal); err != nil {
		return zero, err
	}
	if err := svc.approvals.Consume(ctx, tx, approval); err != nil {
		return zero, err
	}
	trace, ok := rpc.TraceFromContext(ctx)
	if !ok {
		return zero, errors.New("commit requires a trace context")
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO feed_posts (tenant, feed_id, post_id, body, traceparent)
		VALUES ($1, $2, $3, $4, $5)`, principal.Tenant, post.FeedID, approval.Key.OperationID, post.Body, rpc.FormatTraceparent(trace)); err != nil {
		return zero, fmt.Errorf("insert post: %w", err)
	}
	event, err := svc.events.Publish(ctx, tx, principal.Tenant+"/"+post.FeedID, feedEvent{PostID: approval.Key.OperationID})
	if err != nil {
		return zero, err
	}
	if err := svc.enqueueSummary(ctx, tx, principal.Tenant, post.FeedID, event); err != nil {
		return zero, err
	}
	if err := pgcache.Publish(ctx, tx, r.invA, "feed-app", keys); err != nil {
		return zero, err
	}
	if err := outcome.Claim.Complete(ctx, rpc.ReplayResult{
		Version: 1, Status: 201, PublicBytes: []byte(publicReceipt),
		GrantDigest: grantDigest(principal), ApprovalDigest: rpc.ReplayDigest([]byte(approval.ID)),
		ExpiresAt: time.Now().Add(time.Hour),
	}); err != nil {
		return zero, err
	}
	if err := outcome.Claim.Commit(ctx); err != nil {
		return zero, err
	}
	if err := tx.Commit(); err != nil {
		return zero, fmt.Errorf("commit feed write: %w", err)
	}
	return event, nil
}

// rollbackAttempt forces the job insert to fail after the post, replay claim,
// approval consume and event are written. None of the four may survive.
func (r *rehearsal) rollbackAttempt() {
	t := r.t
	t.Helper()
	r.invA = mustTopic[pgcache.Invalidation](t, r.poolA)
	const trigger = `CREATE FUNCTION rehearsal_fail_job() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN RAISE EXCEPTION 'forced job insert failure'; END $$`
	for _, statement := range []string{
		trigger,
		`CREATE TRIGGER rehearsal_fail_job BEFORE INSERT ON wire_jobs FOR EACH ROW EXECUTE FUNCTION rehearsal_fail_job()`,
	} {
		if _, err := r.poolA.ExecContext(r.ctx, statement); err != nil {
			t.Fatal(err)
		}
	}
	r.tl("rollback-attempt", "forcing job insert failure on A")
	_, err := r.rehearsalCommit(r.commitCtx, r.poolA, r.svcA, r.principal, r.approval, r.post, r.keys())
	if err == nil {
		t.Fatal("commit succeeded despite forced job failure")
	}
	if got := r.count(r.poolA); got != (effects{}) {
		t.Fatalf("rolled-back write left posts/events/jobs/replays = %+v, want zero", got)
	}
	var state string
	if err := r.poolA.QueryRowContext(r.ctx, `SELECT state FROM wire_approvals WHERE id = $1`, r.approval.ID).Scan(&state); err != nil {
		t.Fatal(err)
	}
	if state != "approved" {
		t.Fatalf("approval state after rollback = %q, want approved (consume rolled back)", state)
	}
	for _, statement := range []string{
		`DROP TRIGGER rehearsal_fail_job ON wire_jobs`,
		`DROP FUNCTION rehearsal_fail_job()`,
	} {
		if _, err := r.poolA.ExecContext(r.ctx, statement); err != nil {
			t.Fatal(err)
		}
	}
	r.tl("rollback-verified", "posts/events/jobs/replays all zero; approval still approved")
}

func (r *rehearsal) keys() []cache.Key {
	return []cache.Key{r.listKey, r.summaryKey, r.recentKey}
}

func mustTopic[T any](t *testing.T, pool *sql.DB) *pgevent.Topic[T] {
	t.Helper()
	topic, err := pgevent.New[T](pool)
	if err != nil {
		t.Fatal(err)
	}
	return topic
}

// loadList and loadSummary are the authoritative reads behind B's cache.
func (r *rehearsal) loadList(ctx context.Context) (string, error) {
	var got string
	err := r.poolB.QueryRowContext(ctx, `SELECT COALESCE(string_agg(post_id, ',' ORDER BY post_id), '')
		FROM feed_posts WHERE tenant = $1 AND feed_id = $2`, r.principal.Tenant, r.post.FeedID).Scan(&got)
	return got, err
}

func (r *rehearsal) loadSummary(ctx context.Context) (string, error) {
	var got string
	err := r.poolB.QueryRowContext(ctx, `SELECT count(*)::text FROM feed_posts
		WHERE tenant = $1 AND feed_id = $2`, r.principal.Tenant, r.post.FeedID).Scan(&got)
	return got, err
}

// warmReplicaB trusts B's cache with a consistent snapshot, then fills the
// list and summary keys before the commit.
func (r *rehearsal) warmReplicaB() {
	t := r.t
	t.Helper()
	r.invB = mustTopic[pgcache.Invalidation](t, r.poolB)
	backend, err := cache.New(cache.Limits[string]{Entries: 16, Bytes: 1 << 16, Pending: 8})
	if err != nil {
		t.Fatal(err)
	}
	replica, err := pgcache.New("feed-app", backend, r.invB)
	if err != nil {
		t.Fatal(err)
	}
	r.cacheB = replica
	tx, err := r.poolB.BeginTx(r.ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	watermarks, err := pgcache.Watermarks(r.ctx, tx, r.invB, "feed-app")
	_ = tx.Rollback()
	if err != nil {
		t.Fatal(err)
	}
	if err := replica.Reset(r.ctx, watermarks); err != nil {
		t.Fatal(err)
	}
	if err := replica.CatchUp(r.ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := replica.Load(r.ctx, r.listKey, time.Minute, r.loadList); err != nil {
		t.Fatal(err)
	}
	if _, err := replica.Load(r.ctx, r.summaryKey, time.Minute, r.loadSummary); err != nil {
		t.Fatal(err)
	}
	for key, want := range map[cache.Key]string{r.listKey: "", r.summaryKey: "0"} {
		got, hit, err := replica.Lookup(r.ctx, key)
		if err != nil || !hit || got != want {
			t.Fatalf("warm B %v: got (%q, hit=%t, %v), want (%q, true)", key, got, hit, err, want)
		}
	}
	r.tl("warm-b", "list and summary cached on B before commit")
	r.startStaleFill()
}

// startStaleFill begins a fill of the recent key on B before the commit. The
// fill reads the pre-commit state, then parks until released.
func (r *rehearsal) startStaleFill() {
	r.staleRead = make(chan struct{})
	r.staleRelease = make(chan struct{})
	r.staleDone = make(chan error, 1)
	go func() {
		_, err := r.cacheB.Load(r.ctx, r.recentKey, time.Minute, func(ctx context.Context) (string, error) {
			value, err := r.loadList(ctx)
			if err != nil {
				return "", err
			}
			close(r.staleRead)
			select {
			case <-r.staleRelease:
				return value, nil
			case <-ctx.Done():
				return "", ctx.Err()
			}
		})
		r.staleDone <- err
	}()
	select {
	case <-r.staleRead:
	case <-time.After(10 * time.Second):
		r.t.Fatal("stale fill did not read before the commit")
	}
	r.tl("stale-fill-parked", "B fill of %s read pre-commit state and is parked", r.recentKey.Name)
}

// commitOnA writes the post through the composed transaction on instance A.
func (r *rehearsal) commitOnA() {
	t := r.t
	t.Helper()
	r.tl("commit-start", "A writes post %s", r.opID)
	event, err := r.rehearsalCommit(r.commitCtx, r.poolA, r.svcA, r.principal, r.approval, r.post, r.keys())
	if err != nil {
		t.Fatalf("commit on A: %v", err)
	}
	r.committed = event
	r.committedAt = time.Now()
	r.tl("commit", "event_id=%s sequence=%d", event.ID, event.Sequence)
	if event.Traceparent != rpc.FormatTraceparent(r.trace) {
		t.Fatalf("event traceparent = %q, want commit trace", event.Traceparent)
	}
	if got := r.count(r.poolA); got != (effects{1, 1, 1, 1}) {
		t.Fatalf("after commit posts/events/jobs/replays = %+v, want one of each", got)
	}
}

// recoverCacheOnB proves that B's warm entries and its parked stale fill are
// handled without any wake-up: periodic catch-up must evict the committed keys,
// and the fill that read before the commit must not be stored afterwards.
func (r *rehearsal) recoverCacheOnB() {
	t := r.t
	t.Helper()
	runCtx, stopRun := context.WithCancel(r.ctx)
	defer stopRun()
	runErr := make(chan error, 1)
	go func() { runErr <- r.cacheB.Run(runCtx, 20*time.Millisecond) }()
	r.tl("b-catchup-running", "no notification delivered to B; bounded periodic catch-up only")

	deadline := time.Now().Add(10 * time.Second)
	for {
		_, listHit, _ := r.cacheB.Lookup(r.ctx, r.listKey)
		_, summaryHit, _ := r.cacheB.Lookup(r.ctx, r.summaryKey)
		if !listHit && !summaryHit {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("periodic catch-up did not evict committed list and summary keys within 10s")
		}
		select {
		case <-r.ctx.Done():
			t.Fatal(r.ctx.Err())
		case <-time.After(10 * time.Millisecond):
		}
	}
	r.tl("b-evicted", "list and summary evicted by catch-up alone")

	// An explicit catch-up returns only after every shard applied the commit's
	// invalidations, so the parked fill finishes after the epoch has advanced.
	if err := r.cacheB.CatchUp(r.ctx); err != nil {
		t.Fatal(err)
	}
	close(r.staleRelease)
	select {
	case err := <-r.staleDone:
		if err != nil {
			t.Fatalf("stale fill: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("stale fill did not return after release")
	}
	if _, hit, _ := r.cacheB.Lookup(r.ctx, r.recentKey); hit {
		t.Fatal("stale fill racing the commit was stored in B's cache")
	}
	r.tl("stale-fill-rejected", "parked pre-commit fill returned but was not stored")
	// Run reports the cancellation that interrupted its in-flight CatchUp. Any
	// other error means the replica lost its trust, which the test must fail.
	stopRun()
	if err := <-runErr; err != nil && !errors.Is(err, context.Canceled) {
		t.Fatalf("catch-up loop: %v", err)
	}
	// A canceled CatchUp distrusts every shard (fail closed), so the replica
	// serves no hits until a later catch-up drains the logs again.
	if err := r.cacheB.CatchUp(r.ctx); err != nil {
		t.Fatalf("catch-up after loop stop: %v", err)
	}

	list, err := r.cacheB.Load(r.ctx, r.listKey, time.Minute, r.loadList)
	if err != nil || list != r.opID {
		t.Fatalf("list after recovery = (%q, %v), want committed operation %q", list, err, r.opID)
	}
	summary, err := r.cacheB.Load(r.ctx, r.summaryKey, time.Minute, r.loadSummary)
	if err != nil || summary != "1" {
		t.Fatalf("summary after recovery = (%q, %v), want \"1\"", summary, err)
	}
	recent, err := r.cacheB.Load(r.ctx, r.recentKey, time.Minute, r.loadList)
	if err != nil || recent != r.opID {
		t.Fatalf("recent after recovery = (%q, %v), want %q", recent, err, r.opID)
	}
	if _, hit, _ := r.cacheB.Lookup(r.ctx, r.recentKey); !hit {
		t.Fatal("fresh fill after recovery was not cached on a trusted shard")
	}
	r.tl("b-cache-current", "list=%q summary=%s recent=%q", list, summary, recent)
}

// replayOnB repeats the operation key on B. It must return the recorded
// receipt and leave the post, event, job and replay row unchanged.
func (r *rehearsal) replayOnB() {
	t := r.t
	t.Helper()
	res, err := r.svcB.Resume(r.ctx, r.principal, r.approval.ID, r.opID, r.post)
	if err != nil {
		t.Fatalf("replay on B: %v", err)
	}
	if !res.Replayed || string(res.PublicBytes) != publicReceipt {
		t.Fatalf("replay on B = %+v, want recorded receipt %s", res, publicReceipt)
	}
	if got := r.count(r.poolB); got != (effects{1, 1, 1, 1}) {
		t.Fatalf("after replay on B posts/events/jobs/replays = %+v, want unchanged one of each", got)
	}
	r.tl("replay-b", "operation key repeated on B: recorded receipt returned, no second effect")
}

// checkDelivery asserts the page holds exactly the committed event.
func (r *rehearsal) checkDelivery(label string, page []pgevent.Event[feedEvent]) {
	r.t.Helper()
	if len(page) != 1 || page[0].ID != r.committed.ID || page[0].Sequence != r.committed.Sequence ||
		page[0].Value.PostID != r.opID || page[0].Traceparent != rpc.FormatTraceparent(r.trace) {
		r.t.Fatalf("%s delivered %+v, want exactly committed event %+v", label, page, r.committed)
	}
}

// readBatch reads one page after the consumer's durable acknowledgement and,
// when ack is true, records the last sequence in the same transaction shape a
// real consumer would use.
func (r *rehearsal) readBatch(pool *sql.DB, topic *pgevent.Topic[feedEvent], consumer string, ack bool) []pgevent.Event[feedEvent] {
	r.t.Helper()
	var after uint64
	if err := pool.QueryRowContext(r.ctx, `SELECT COALESCE((SELECT sequence FROM feed_consumer_acks WHERE consumer = $1), 0)`, consumer).Scan(&after); err != nil {
		r.t.Fatalf("%s ack cursor: %v", consumer, err)
	}
	page, err := topic.Read(r.ctx, r.stream, after, 10)
	if err != nil {
		r.t.Fatalf("%s read: %v", consumer, err)
	}
	if !ack || len(page) == 0 {
		return page
	}
	tx, err := pool.BeginTx(r.ctx, nil)
	if err != nil {
		r.t.Fatal(err)
	}
	if _, err := tx.ExecContext(r.ctx, `INSERT INTO feed_consumer_acks (consumer, sequence) VALUES ($1, $2)
		ON CONFLICT (consumer) DO UPDATE SET sequence = EXCLUDED.sequence`, consumer, page[len(page)-1].Sequence); err != nil {
		_ = tx.Rollback()
		r.t.Fatalf("%s acknowledge: %v", consumer, err)
	}
	if err := tx.Commit(); err != nil {
		r.t.Fatal(err)
	}
	return page
}

// readersCrashAndRecover kills reader A after it receives the event and before
// it acknowledges, then restarts A. B reads throughout.
func (r *rehearsal) readersCrashAndRecover() {
	t := r.t
	t.Helper()
	received := r.readBatch(r.poolA, r.svcA.events, "reader-a", false)
	r.checkDelivery("reader-a before crash", received)
	r.tl("reader-a-received", "event_id=%s sequence=%d not acknowledged", r.committed.ID, r.committed.Sequence)
	if err := r.poolA.Close(); err != nil {
		t.Fatal(err)
	}
	r.tl("reader-a-killed", "instance A pool closed before acknowledgement")

	fromB := r.readBatch(r.poolB, r.svcB.events, "reader-b", true)
	r.checkDelivery("reader-b", fromB)
	r.tl("reader-b-acked", "event_id=%s sequence=%d", fromB[0].ID, fromB[0].Sequence)

	poolA2 := openPool(t, r.ctx, r.dsn)
	poolA2.SetMaxOpenConns(4)
	svcA2, err := New(poolA2)
	if err != nil {
		t.Fatal(err)
	}
	r.poolA, r.svcA = poolA2, svcA2
	r.tl("reader-a-restarted", "new pool; durable cursor still 0")
	recovered := r.readBatch(poolA2, svcA2.events, "reader-a", true)
	r.checkDelivery("reader-a restarted", recovered)
	r.tl("reader-a-recovered", "event_id=%s sequence=%d", recovered[0].ID, recovered[0].Sequence)
	for label, topic := range map[string]*pgevent.Topic[feedEvent]{"reader-a": svcA2.events, "reader-b": r.svcB.events} {
		page, err := topic.Read(r.ctx, r.stream, r.committed.Sequence, 10)
		if err != nil || len(page) != 0 {
			t.Fatalf("%s read past acknowledged sequence = (%+v, %v), want no duplicate", label, page, err)
		}
	}
	r.tl("readers-converged", "both consumers hold one event ID; elapsed=%s since commit", time.Since(r.committedAt))
}

// jobCrashAndFence lets worker A perform the summary effect and die before
// acknowledgement. Worker B must wait for lease expiry, take the next fencing
// generation, and leave exactly one durable effect. A's late ack is rejected.
func (r *rehearsal) jobCrashAndFence() {
	t := r.t
	t.Helper()
	var invocations int
	var traces []string
	handler := func(pool *sql.DB, kill context.CancelFunc) func(context.Context, Summary) error {
		return func(ctx context.Context, s Summary) error {
			trace, ok := rpc.TraceFromContext(ctx)
			if !ok {
				return errors.New("summary handler lost its trace")
			}
			traces = append(traces, trace.TraceID)
			if _, err := pool.ExecContext(ctx, `INSERT INTO feed_summaries (tenant, post_id) VALUES ($1, $2)
				ON CONFLICT (tenant, post_id) DO NOTHING`, s.Tenant, s.PostID); err != nil {
				return err
			}
			invocations++
			if kill != nil {
				kill()
			}
			return nil
		}
	}

	job1, err := r.svcA.jobs.ClaimOrdered(r.ctx, "worker-a", 400*time.Millisecond)
	if err != nil {
		t.Fatalf("worker A claim: %v", err)
	}
	r.tl("worker-a-claimed", "generation=%d attempt=%d lease=400ms", job1.Generation, job1.Attempt)
	workerCtx, kill := context.WithCancel(r.ctx)
	err = r.svcA.runSummary(workerCtx, job1, handler(r.poolA, kill))
	kill()
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("worker A run = %v, want cancellation before acknowledgement", err)
	}
	r.tl("worker-a-killed", "effect committed; acknowledgement never sent")

	job2 := claimAfterLeaseExpiry(t, r.ctx, r.svcB.jobs, "worker-b")
	if job2.Generation != job1.Generation+1 {
		t.Fatalf("fencing generation after expiry = %d, want %d", job2.Generation, job1.Generation+1)
	}
	r.tl("worker-b-claimed", "after lease expiry generation=%d attempt=%d", job2.Generation, job2.Attempt)
	if err := r.svcB.runSummary(r.ctx, job2, handler(r.poolB, nil)); err != nil {
		t.Fatalf("worker B run: %v", err)
	}
	if err := r.svcA.jobs.Ack(r.ctx, job1.Scope, job1.Key, job1.Generation); !errors.Is(err, pgjob.ErrLeaseLost) {
		t.Fatalf("stale worker ack = %v, want pgjob.ErrLeaseLost", err)
	}
	var effectRows, completed int
	if err := r.poolB.QueryRowContext(r.ctx, `SELECT count(*) FROM feed_summaries WHERE tenant = $1 AND post_id = $2`,
		r.principal.Tenant, r.opID).Scan(&effectRows); err != nil {
		t.Fatal(err)
	}
	if err := r.poolB.QueryRowContext(r.ctx, `SELECT count(*) FROM wire_jobs WHERE scope = $1 AND completed_at IS NOT NULL`,
		job1.Scope).Scan(&completed); err != nil {
		t.Fatal(err)
	}
	if effectRows != 1 || completed != 1 || invocations != 2 {
		t.Fatalf("effect rows=%d completed=%d handler invocations=%d, want 1, 1, 2", effectRows, completed, invocations)
	}
	for _, id := range traces {
		if id != r.trace.TraceID {
			t.Fatalf("summary attempt trace %s, want commit trace %s", id, r.trace.TraceID)
		}
	}
	r.tl("job-fenced", "effect rows=1 handler invocations=2; stale ack returned ErrLeaseLost")
}

// claimAfterLeaseExpiry polls the database-clock lease until the abandoned
// job is claimable. The poll interval is the only wait.
func claimAfterLeaseExpiry(t *testing.T, ctx context.Context, jobs *pgjob.Queue, worker string) pgjob.Job {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		job, err := jobs.ClaimOrdered(ctx, worker, 5*time.Second)
		if err == nil {
			return job
		}
		if !errors.Is(err, sql.ErrNoRows) {
			t.Fatalf("%s claim: %v", worker, err)
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s did not claim the abandoned job within 10s", worker)
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(25 * time.Millisecond):
		}
	}
}

// protectedDelivery delivers events after stream sequence after while the
// principal's grant is live. It checks the grant before every poll and before
// every delivery, and returns the time it first observed the grant gone.
func protectedDelivery(ctx context.Context, topic *pgevent.Topic[feedEvent], grants *pggrant.Store, principal identity.Principal, stream string, after uint64, deliver func(pgevent.Event[feedEvent])) (time.Time, error) {
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	for {
		revision, err := grants.Revision(ctx, principal)
		if err != nil {
			return time.Time{}, err
		}
		if revision != principal.Revision {
			return time.Now(), nil
		}
		page, err := topic.Read(ctx, stream, after, 10)
		if err != nil {
			return time.Time{}, err
		}
		for _, event := range page {
			revision, err := grants.Revision(ctx, principal)
			if err != nil {
				return time.Time{}, err
			}
			if revision != principal.Revision {
				return time.Now(), nil
			}
			deliver(event)
			after = event.Sequence
		}
		select {
		case <-ctx.Done():
			return time.Time{}, ctx.Err()
		case <-ticker.C:
		}
	}
}

// revokeStopsDelivery revokes the grant on B while A's protected reader idles.
// A must stop within the five-second budget, and nothing committed afterward
// may reach it.
func (r *rehearsal) revokeStopsDelivery() {
	t := r.t
	t.Helper()
	grantsA, err := pggrant.New(r.poolA)
	if err != nil {
		t.Fatal(err)
	}
	grantsB, err := pggrant.New(r.poolB)
	if err != nil {
		t.Fatal(err)
	}
	type outcome struct {
		at  time.Time
		err error
	}
	var delivered []pgevent.Event[feedEvent]
	readerCtx, cancelReader := context.WithTimeout(r.ctx, 10*time.Second)
	defer cancelReader()
	done := make(chan outcome, 1)
	go func() {
		at, err := protectedDelivery(readerCtx, r.svcA.events, grantsA, r.principal, r.stream, r.committed.Sequence,
			func(event pgevent.Event[feedEvent]) { delivered = append(delivered, event) })
		done <- outcome{at, err}
	}()

	t0 := time.Now()
	r.tl("revoke-start", "B revokes grant revision %d", r.principal.Revision)
	revoked, err := grantsB.Revoke(r.ctx, r.principal, r.principal.Revision)
	if err != nil {
		t.Fatalf("revoke on B: %v", err)
	}
	r.tl("revoke-committed", "grant revision now %d", revoked)
	var got outcome
	select {
	case got = <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("protected delivery on A did not stop within the 5s budget")
	}
	if got.err != nil {
		t.Fatalf("protected reader on A: %v", got.err)
	}
	latency := got.at.Sub(t0)
	if latency < 0 || latency >= 5*time.Second {
		t.Fatalf("A observed revocation after %s, want under 5s", latency)
	}
	if len(delivered) != 0 {
		t.Fatalf("protected reader delivered %+v after revocation, want none", delivered)
	}
	r.tl("a-denied", "protected delivery stopped %s after revoke commit (budget 5s)", latency)

	tx, err := r.poolB.BeginTx(r.ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	lockErr := pggrant.Lock(r.ctx, tx, r.principal)
	_ = tx.Rollback()
	if !errors.Is(lockErr, pggrant.ErrConflict) {
		t.Fatalf("write lock after revocation = %v, want pggrant.ErrConflict", lockErr)
	}
	r.tl("b-write-refused", "grant lock after revocation returns ErrConflict")

	// An event committed after denial stays invisible to the protected reader.
	publish, err := r.poolA.BeginTx(r.ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.svcA.events.Publish(r.ctx, publish, r.stream, feedEvent{PostID: "after-revocation"}); err != nil {
		_ = publish.Rollback()
		t.Fatal(err)
	}
	if err := publish.Commit(); err != nil {
		t.Fatal(err)
	}
	denied, err := protectedDelivery(r.ctx, r.svcA.events, grantsA, r.principal, r.stream, r.committed.Sequence,
		func(event pgevent.Event[feedEvent]) { delivered = append(delivered, event) })
	if err != nil || len(delivered) != 0 || denied.IsZero() {
		t.Fatalf("post-revocation delivery = (%v, delivered %+v), want immediate denial and none", err, delivered)
	}
}

// sharedQuota drives one caller's requests through A and B at once. The single
// fixed-window counter must admit exactly the limit and no more.
func (r *rehearsal) sharedQuota() {
	t := r.t
	t.Helper()
	const limit = 10
	const perInstance = 12
	qA, err := pgquota.New(r.poolA, "feed-caller", limit, 24*time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	qB, err := pgquota.New(r.poolB, "feed-caller", limit, 24*time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	key := r.principal.Tenant + "/" + r.principal.Subject
	var allowedA, allowedB atomic.Int32
	errs := make(chan error, 2*perInstance)
	var wg sync.WaitGroup
	for _, fixture := range []struct {
		quota   *pgquota.Quota
		allowed *atomic.Int32
	}{{qA, &allowedA}, {qB, &allowedB}} {
		for range perInstance {
			wg.Add(1)
			go func() {
				defer wg.Done()
				ok, _, err := fixture.quota.Allow(r.ctx, key)
				if err != nil {
					errs <- err
					return
				}
				if ok {
					fixture.allowed.Add(1)
				}
			}()
		}
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("quota: %v", err)
	}
	total := allowedA.Load() + allowedB.Load()
	if total != limit {
		t.Fatalf("admitted %d requests over A and B, want exactly the limit %d", total, limit)
	}
	var stored int
	if err := r.poolB.QueryRowContext(r.ctx, `SELECT max(count) FROM wire_quotas`).Scan(&stored); err != nil {
		t.Fatal(err)
	}
	if stored != limit {
		t.Fatalf("shared counter = %d, want %d", stored, limit)
	}
	for label, q := range map[string]*pgquota.Quota{"A": qA, "B": qB} {
		ok, retry, err := q.Allow(r.ctx, key)
		if err != nil || ok || retry <= 0 {
			t.Fatalf("instance %s after limit = (%t, %s, %v), want denial with retry", label, ok, retry, err)
		}
	}
	r.tl("quota-shared", "limit=%d admitted A=%d B=%d; shared counter=%d", limit, allowedA.Load(), allowedB.Load(), stored)
}
