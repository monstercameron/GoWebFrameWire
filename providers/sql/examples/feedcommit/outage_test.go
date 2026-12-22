package feedcommit

import (
	"bytes"
	"context"
	"database/sql"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/monstercameron/GoWebFrameWerks/app"
	"github.com/monstercameron/GoWebFrameWerks/rpc"
	"github.com/monstercameron/GoWebFrameWire/cache"
	"github.com/monstercameron/GoWebFrameWire/identity"
	"github.com/monstercameron/GoWebFrameWire/providers/sql/internal/pgtest"
	"github.com/monstercameron/GoWebFrameWire/providers/sql/pgcache"
	"github.com/monstercameron/GoWebFrameWire/providers/sql/pgevent"
	"github.com/monstercameron/GoWebFrameWire/providers/sql/pggrant"
	"github.com/monstercameron/GoWebFrameWire/providers/sql/pgreplay"
	wire "github.com/monstercameron/GoWebFrameWire/wire"
)

const (
	// recoveryBudget is the "Recovery" row of docs/budgets.md.
	recoveryBudget = 60 * time.Second
	outageApp      = "outage-app"
	outagePoll     = 100 * time.Millisecond
)

// databaseProxy forwards TCP to PostgreSQL until it is cut. While cut it drops
// every connection, as a stopped or unreachable server does.
type databaseProxy struct {
	listener net.Listener
	upstream string

	mu    sync.Mutex
	down  bool
	conns map[net.Conn]struct{}

	// loseCommit cuts the proxy after the server answers the next COMMIT and
	// before the client sees that answer.
	loseCommit atomic.Bool
}

func newDatabaseProxy(t *testing.T, upstream string) *databaseProxy {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	p := &databaseProxy{listener: ln, upstream: upstream, conns: make(map[net.Conn]struct{})}
	var wg sync.WaitGroup
	wg.Go(func() {
		for {
			client, err := ln.Accept()
			if err != nil {
				return
			}
			wg.Go(func() { p.serve(client) })
		}
	})
	t.Cleanup(func() {
		_ = ln.Close()
		p.cut()
		wg.Wait()
	})
	return p
}

// track registers c, or closes it when the proxy is down.
func (p *databaseProxy) track(c net.Conn) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.down {
		_ = c.Close()
		return false
	}
	p.conns[c] = struct{}{}
	return true
}

func (p *databaseProxy) release(c net.Conn) {
	_ = c.Close()
	p.mu.Lock()
	delete(p.conns, c)
	p.mu.Unlock()
}

func (p *databaseProxy) cut() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.down = true
	for c := range p.conns {
		_ = c.Close()
	}
}

func (p *databaseProxy) restore() {
	p.mu.Lock()
	p.down = false
	p.mu.Unlock()
}

func (p *databaseProxy) serve(client net.Conn) {
	if !p.track(client) {
		return
	}
	defer p.release(client)
	server, err := net.DialTimeout("tcp", p.upstream, 5*time.Second)
	if err != nil {
		return
	}
	if !p.track(server) {
		return
	}
	defer p.release(server)

	var losing atomic.Bool
	replies := make(chan struct{})
	go func() {
		defer close(replies)
		defer client.Close()
		buf := make([]byte, 32<<10)
		for {
			n, err := server.Read(buf)
			if n > 0 {
				if losing.Load() {
					p.cut()
					return
				}
				if _, err := client.Write(buf[:n]); err != nil {
					return
				}
			}
			if err != nil {
				return
			}
		}
	}()
	buf := make([]byte, 32<<10)
	for {
		n, err := client.Read(buf)
		if n > 0 {
			if bytes.Contains(bytes.ToLower(buf[:n]), []byte("commit\x00")) && p.loseCommit.CompareAndSwap(true, false) {
				losing.Store(true)
			}
			if _, err := server.Write(buf[:n]); err != nil {
				break
			}
		}
		if err != nil {
			break
		}
	}
	_ = server.Close()
	<-replies
}

// outageInstance is one app instance: its own pool, readiness endpoint, cache
// replica and protected readers, all behind the shared proxy.
type outageInstance struct {
	name   string
	pool   *sql.DB
	events *pgevent.Topic[feedEvent]
	grants *pggrant.Store
	health http.Handler
	cache  *pgcache.Cache[string]

	mu        sync.Mutex
	delivered map[string][]pgevent.Event[feedEvent]
	denied    map[string]bool
	stale     int
}

func newOutageInstance(t *testing.T, ctx context.Context, name, dsn string) *outageInstance {
	t.Helper()
	pool := openPool(t, ctx, dsn)
	pool.SetMaxOpenConns(8)
	grants, err := pggrant.New(pool)
	if err != nil {
		t.Fatal(err)
	}
	server, err := wire.New(wire.WithRequiredCheck("postgres", pool.PingContext))
	if err != nil {
		t.Fatal(err)
	}
	backend, err := cache.New(cache.Limits[string]{Entries: 16, Bytes: 1 << 16, Pending: 8})
	if err != nil {
		t.Fatal(err)
	}
	replica, err := pgcache.New(outageApp, backend, mustTopic[pgcache.Invalidation](t, pool))
	if err != nil {
		t.Fatal(err)
	}
	return &outageInstance{
		name: name, pool: pool, events: mustTopic[feedEvent](t, pool), grants: grants, cache: replica,
		health:    app.New(nil).Handler(append([]app.HandlerOption{app.WithHealthChecks("/live", "/ready")}, server.HealthOptions()...)...),
		delivered: make(map[string][]pgevent.Event[feedEvent]),
		denied:    make(map[string]bool),
	}
}

func (in *outageInstance) ready() bool {
	rec := httptest.NewRecorder()
	in.health.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/ready", nil))
	return rec.Code == http.StatusOK
}

// read runs one protected reader and restarts it from its own cursor after a
// database error. It ends when the grant is gone or ctx is done.
func (in *outageInstance) read(ctx context.Context, p identity.Principal, stream string) {
	var after uint64
	for ctx.Err() == nil {
		_, err := protectedDelivery(ctx, in.events, in.grants, p, stream, after, func(event pgevent.Event[feedEvent]) {
			after = event.Sequence
			in.mu.Lock()
			in.delivered[stream] = append(in.delivered[stream], event)
			in.mu.Unlock()
		})
		if err == nil {
			in.mu.Lock()
			in.denied[stream] = true
			in.mu.Unlock()
			return
		}
		sleep(ctx, outagePoll)
	}
}

func (in *outageInstance) snapshot(stream string) (events []pgevent.Event[feedEvent], denied bool) {
	in.mu.Lock()
	defer in.mu.Unlock()
	return append([]pgevent.Event[feedEvent](nil), in.delivered[stream]...), in.denied[stream]
}

func sleep(ctx context.Context, d time.Duration) {
	select {
	case <-ctx.Done():
	case <-time.After(d):
	}
}

func eventually(t *testing.T, ctx context.Context, within time.Duration, what string, ok func() bool) {
	t.Helper()
	deadline := time.Now().Add(within)
	for !ok() {
		if ctx.Err() != nil || time.Now().After(deadline) {
			t.Fatalf("not reached within %s: %s", within, what)
		}
		sleep(ctx, 20*time.Millisecond)
	}
}

// outageWrite commits one replay-guarded effect with its event and cache
// invalidation. replayed reports that an earlier attempt had already committed.
func outageWrite(ctx context.Context, pool *sql.DB, p identity.Principal, stream, op string, key cache.Key) (replayed bool, err error) {
	events, err := pgevent.New[feedEvent](pool)
	if err != nil {
		return false, err
	}
	invalidations, err := pgevent.New[pgcache.Invalidation](pool)
	if err != nil {
		return false, err
	}
	tx, err := pool.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer func() { _ = tx.Rollback() }()
	outcome, err := pgreplay.New(tx).Claim(ctx, replayKey(p, op), rpc.ReplayDigest([]byte(op)), time.Now().Add(time.Hour))
	if err != nil {
		return false, err
	}
	if err := pggrant.Lock(ctx, tx, p); err != nil {
		return false, err
	}
	switch outcome.State {
	case rpc.ReplayReplayed:
		return true, tx.Commit()
	case rpc.ReplayAcquired:
	default:
		return false, fmt.Errorf("replay state %d", outcome.State)
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO outage_effects (op) VALUES ($1)`, op); err != nil {
		return false, err
	}
	if _, err := events.Publish(ctx, tx, stream, feedEvent{PostID: op}); err != nil {
		return false, err
	}
	if err := pgcache.Publish(ctx, tx, invalidations, outageApp, []cache.Key{key}); err != nil {
		return false, err
	}
	if err := outcome.Claim.Complete(ctx, rpc.ReplayResult{Version: 1, Status: 201, ExpiresAt: time.Now().Add(time.Hour)}); err != nil {
		return false, err
	}
	if err := outcome.Claim.Commit(ctx); err != nil {
		return false, err
	}
	return false, tx.Commit()
}

// TestTwoInstancesRecoverFromDatabaseOutage cuts PostgreSQL away from two
// instances and measures how long both take to become ready and current again.
// The cut begins by losing a commit acknowledgement. While it lasts, a grant is
// revoked and new events commit through a connection the instances cannot see.
// WIRE_OUTAGE sets the length; the budget's own procedure uses 30s.
func TestTwoInstancesRecoverFromDatabaseOutage(t *testing.T) {
	dsn := pgtest.DSN(t)
	outage := 2 * time.Second
	if raw := os.Getenv("WIRE_OUTAGE"); raw != "" {
		d, err := time.ParseDuration(raw)
		if err != nil || d < time.Second {
			t.Fatalf("WIRE_OUTAGE = %q, want a duration of at least 1s", raw)
		}
		outage = d
	}
	ctx, cancel := context.WithTimeout(t.Context(), outage+recoveryBudget+30*time.Second)
	defer cancel()

	u, err := url.Parse(dsn)
	if err != nil || u.Host == "" {
		t.Skip("WIRE_POSTGRES_DSN must be a URL so the test can route it through a proxy")
	}
	proxy := newDatabaseProxy(t, u.Host)
	u.Host = proxy.listener.Addr().String()
	q := u.Query()
	q.Set("sslmode", "disable") // The proxy recognizes COMMIT in the clear.
	u.RawQuery = q.Encode()

	// direct reaches PostgreSQL throughout the outage. It stands for the
	// authority itself and for writers the two instances cannot see.
	direct := openPool(t, ctx, dsn)
	for _, statement := range []string{
		pgevent.HeadSchema, pgevent.EventSchema, pggrant.Schema, pgreplay.Schema,
		`CREATE TABLE outage_effects (op text NOT NULL)`,
	} {
		if _, err := direct.ExecContext(ctx, statement); err != nil {
			t.Fatal(err)
		}
	}
	directGrants, err := pggrant.New(direct)
	if err != nil {
		t.Fatal(err)
	}
	principal := func(tenant string) identity.Principal {
		grant := pggrant.Grant{Tenant: tenant, Subject: "subject", Issuer: "issuer", Audience: "feed",
			ClientID: "client", GrantID: "grant-" + tenant, ExpiresAt: time.Now().Add(time.Hour)}
		revision, err := directGrants.Provision(ctx, grant, 0)
		if err != nil {
			t.Fatal(err)
		}
		return identity.Principal{Tenant: tenant, Subject: grant.Subject, Issuer: grant.Issuer, Audience: grant.Audience,
			ClientID: grant.ClientID, GrantID: grant.GrantID, Revision: revision, Delegated: true, ExpiresAt: grant.ExpiresAt}
	}
	kept, revoked := principal("kept"), principal("revoked")
	const keptStream, revokedStream = "kept/feed", "revoked/feed"
	key := cache.Key{Scope: "kept", Name: "count"}
	write := func(pool *sql.DB, p identity.Principal, stream, op string) (bool, error) {
		attempt, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		return outageWrite(attempt, pool, p, stream, op, key)
	}
	mustWrite := func(pool *sql.DB, p identity.Principal, stream, op string) {
		t.Helper()
		if replayed, err := write(pool, p, stream, op); err != nil || replayed {
			t.Fatalf("write %s = (replayed %t, %v), want a fresh commit", op, replayed, err)
		}
	}

	instances := []*outageInstance{
		newOutageInstance(t, ctx, "a", u.String()),
		newOutageInstance(t, ctx, "b", u.String()),
	}
	background, stop := context.WithCancel(ctx)
	var workers sync.WaitGroup
	t.Cleanup(func() { stop(); workers.Wait() })
	count := func(pool *sql.DB) func(context.Context) (string, error) {
		return func(ctx context.Context) (n string, err error) {
			err = pool.QueryRowContext(ctx, `SELECT count(*)::text FROM outage_effects`).Scan(&n)
			return n, err
		}
	}
	for _, in := range instances {
		workers.Go(func() { in.read(background, kept, keptStream) })
		workers.Go(func() { in.read(background, revoked, revokedStream) })
		workers.Go(func() {
			for background.Err() == nil {
				_ = in.cache.Run(background, outagePoll)
				sleep(background, outagePoll)
			}
		})
	}

	// Steady state: both ready, both readers current, both caches warm.
	mustWrite(instances[0].pool, kept, keptStream, "before-a")
	mustWrite(instances[1].pool, kept, keptStream, "before-b")
	mustWrite(direct, revoked, revokedStream, "before-revocation")
	for _, in := range instances {
		eventually(t, ctx, 10*time.Second, in.name+" ready and current before the outage", func() bool {
			keptEvents, _ := in.snapshot(keptStream)
			revokedEvents, _ := in.snapshot(revokedStream)
			value, err := in.cache.Load(ctx, key, time.Hour, count(in.pool))
			_, hit, _ := in.cache.Lookup(ctx, key)
			return in.ready() && len(keptEvents) == 2 && len(revokedEvents) == 1 && err == nil && hit && value == "3"
		})
	}

	// The outage starts with a commit that PostgreSQL applied but A never saw.
	proxy.loseCommit.Store(true)
	if _, err := write(instances[0].pool, kept, keptStream, "ambiguous"); err == nil {
		t.Fatal("write with a lost commit acknowledgement reported success")
	}
	cutAt := time.Now()
	var committed int
	if err := direct.QueryRowContext(ctx, `SELECT count(*) FROM outage_effects WHERE op = 'ambiguous'`).Scan(&committed); err != nil || committed != 1 {
		t.Fatalf("ambiguous effect rows = (%d, %v), want 1: the lost-acknowledgement case did not occur", committed, err)
	}

	for _, in := range instances {
		eventually(t, ctx, 10*time.Second, in.name+" withdraws readiness and stops trusting its cache", func() bool {
			_, hit, _ := in.cache.Lookup(ctx, key)
			return !in.ready() && !hit
		})
	}
	t.Logf("both instances unready %s after the cut", time.Since(cutAt).Round(time.Millisecond))

	// From here no cache hit may return the pre-outage value.
	for _, in := range instances {
		workers.Go(func() {
			for background.Err() == nil {
				if value, hit, _ := in.cache.Lookup(background, key); hit && value == "3" {
					in.mu.Lock()
					in.stale++
					in.mu.Unlock()
				}
				sleep(background, time.Millisecond)
			}
		})
	}
	if _, err := directGrants.Revoke(ctx, revoked, revoked.Revision); err != nil {
		t.Fatal(err)
	}
	mustWrite(direct, kept, keptStream, "during-outage")
	// The revoked principal can no longer write, so append its event directly.
	hidden := mustTopic[feedEvent](t, direct)
	tx, err := direct.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := hidden.Publish(ctx, tx, revokedStream, feedEvent{PostID: "after-revocation"}); err != nil {
		_ = tx.Rollback()
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}

	// Each instance keeps retrying one operation under its original ID.
	type writeResult struct {
		op       string
		replayed bool
		attempts int
	}
	results := make(chan writeResult, 2)
	for i, op := range []string{"ambiguous", "started-in-outage"} {
		workers.Go(func() {
			for attempts := 1; background.Err() == nil; attempts++ {
				if replayed, err := write(instances[i].pool, kept, keptStream, op); err == nil {
					results <- writeResult{op, replayed, attempts}
					return
				}
				sleep(background, outagePoll)
			}
		})
	}

	sleep(ctx, time.Until(cutAt.Add(outage)))
	for _, in := range instances {
		if in.ready() {
			t.Fatalf("%s is ready while PostgreSQL is unreachable", in.name)
		}
		if events, _ := in.snapshot(keptStream); len(events) > 3 {
			t.Fatalf("%s delivered %d events during the outage", in.name, len(events))
		}
	}
	select {
	case r := <-results:
		t.Fatalf("operation %s finished during the outage: %+v", r.op, r)
	default:
	}

	proxy.restore()
	restoredAt := time.Now()
	wantOps := []string{"before-a", "before-b", "ambiguous", "during-outage", "started-in-outage"}
	for _, in := range instances {
		eventually(t, ctx, recoveryBudget-time.Since(restoredAt), in.name+" ready, current and serving its cache", func() bool {
			events, _ := in.snapshot(keptStream)
			_, denied := in.snapshot(revokedStream)
			value, err := in.cache.Load(ctx, key, time.Hour, count(in.pool))
			_, hit, _ := in.cache.Lookup(ctx, key)
			return in.ready() && denied && len(events) >= len(wantOps) && err == nil && hit && value == "6"
		})
	}
	recovery := time.Since(restoredAt)
	if recovery > recoveryBudget {
		t.Fatalf("recovery took %s, want at most %s", recovery, recoveryBudget)
	}
	for range 2 {
		select {
		case r := <-results:
			if want := r.op == "ambiguous"; r.replayed != want {
				t.Errorf("operation %s replayed = %t, want %t", r.op, r.replayed, want)
			}
			t.Logf("operation %s: attempts=%d replayed=%t", r.op, r.attempts, r.replayed)
		case <-ctx.Done():
			t.Fatal("a retried write never finished")
		}
	}

	// Let late duplicates or stale deliveries surface before the final check.
	sleep(ctx, time.Second)
	stop()
	workers.Wait()

	rows, err := direct.QueryContext(ctx, `SELECT op, count(*) FROM outage_effects GROUP BY op`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	effects := make(map[string]int)
	for rows.Next() {
		var op string
		var n int
		if err := rows.Scan(&op, &n); err != nil {
			t.Fatal(err)
		}
		effects[op] = n
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	for _, op := range append([]string{"before-revocation"}, wantOps...) {
		if effects[op] != 1 {
			t.Errorf("operation %s has %d effects, want 1", op, effects[op])
		}
	}
	for _, in := range instances {
		events, _ := in.snapshot(keptStream)
		seen := make(map[string]int)
		for i, event := range events {
			if event.Sequence != uint64(i+1) {
				t.Errorf("%s delivery %d has sequence %d, want %d", in.name, i, event.Sequence, i+1)
			}
			seen[event.Value.PostID]++
		}
		for _, op := range wantOps {
			if seen[op] != 1 {
				t.Errorf("%s delivered %s %d times, want once", in.name, op, seen[op])
			}
		}
		hiddenEvents, _ := in.snapshot(revokedStream)
		if len(hiddenEvents) != 1 || hiddenEvents[0].Value.PostID != "before-revocation" {
			t.Errorf("%s revoked reader received %+v, want only the event before revocation", in.name, hiddenEvents)
		}
		if in.stale != 0 {
			t.Errorf("%s served %d stale cache hits after losing PostgreSQL", in.name, in.stale)
		}
	}
	t.Logf("recovery outage=%s recovered_in=%s budget=%s", outage, recovery.Round(time.Millisecond), recoveryBudget)
}
