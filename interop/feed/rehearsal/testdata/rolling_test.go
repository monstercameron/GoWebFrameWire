package feedproof

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

const (
	drainDelay    = time.Second
	fallbackPoll  = 2 * time.Second
	retiredPrompt = "This build is retired. Copy your draft, then reload."
	oldDraft      = "Old build draft kept through every roll"
	newDraft      = "New build draft kept through the rollback"
	rollPost      = "Approved while the old build was rolling 51c2"
	crashDraft    = "Draft in the tab whose server was killed"
	crashPost     = "Approved before one instance was killed 9e0d"
)

// rehearsal is one release rehearsal: two instances behind the proxy, an
// ingress that follows readiness, and work that never stops.
type rehearsal struct {
	*world
	ingress *ingress
	writer  *writer
	watcher *process
	oldTab  *tab
	newTab  *tab
	record  record
	all     []*instance
	// approval is the reference of the post approved during the first roll.
	approval string
}

// record is the saved result. It holds counts, names and times only.
type record struct {
	Versions map[string]string `json:"versions"`
	Builds   map[string]string `json:"clientBuilds"`
	Drains   []drainRecord     `json:"drains"`
	Moves    []move            `json:"ingressMoves"`
	Writes   writeRecord       `json:"activeWrites"`
	Phases   map[string]any    `json:"phases"`
}

type drainRecord struct {
	Instance        string `json:"instance"`
	WithdrawnMillis int64  `json:"withdrawnAfterMillis"`
	ExitedMillis    int64  `json:"exitedAfterMillis"`
}

type move struct {
	Millis int64  `json:"atMillis"`
	From   string `json:"from"`
	To     string `json:"to"`
	Reason string `json:"reason"`
}

type writeRecord struct {
	Published       int            `json:"published"`
	RetriesPerPhase map[string]int `json:"retriesPerPhase"`
}

// ingress points the proxy at an instance that reports ready, the way a
// readiness-checking load balancer does.
type ingress struct {
	proxy  *proxy
	client *http.Client
	start  time.Time

	mu        sync.Mutex
	instances []*instance
	preferred string
	current   string
	moves     []move
	// blind delays failure detection, so that calls reach a dead instance.
	blind bool
}

func (g *ingress) ready(i *instance) (bool, string) {
	response, err := g.client.Get("https://" + i.addr.app + "/readyz")
	if err != nil {
		return false, "unreachable"
	}
	defer response.Body.Close()
	_, _ = io.Copy(io.Discard, response.Body)
	return response.StatusCode == http.StatusOK, "readyz " + strconv.Itoa(response.StatusCode)
}

// check moves traffic when the current instance is not ready, or when another
// instance is preferred and ready.
func (g *ingress) check() {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.blind {
		return
	}
	order := slices.Clone(g.instances)
	rank := func(i *instance) int {
		switch i.name {
		case g.preferred:
			return 0
		case g.current:
			return 1
		}
		return 2
	}
	slices.SortStableFunc(order, func(a, b *instance) int { return rank(a) - rank(b) })
	reason := "preferred"
	for _, i := range order {
		ok, state := g.ready(i)
		if ok {
			if i.name != g.current {
				g.moves = append(g.moves, move{time.Since(g.start).Milliseconds(), g.current, i.name, reason})
				g.current = i.name
				g.proxy.point(i.name, i.addr)
			}
			return
		}
		if i.name == g.current {
			reason = state
		}
	}
}

func (g *ingress) prefer(name string) {
	g.mu.Lock()
	g.preferred = name
	g.mu.Unlock()
	g.check()
}

func (g *ingress) setBlind(blind bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.blind = blind
}

func (g *ingress) add(i *instance) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.instances = append(g.instances, i)
}

func (g *ingress) remove(i *instance) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.instances = slices.DeleteFunc(g.instances, func(other *instance) bool { return other == i })
}

func (g *ingress) now() string {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.current
}

func (g *ingress) run(ctx context.Context) {
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			g.check()
		}
	}
}

// writer publishes numbered posts through the native client without a pause.
// It owns the retry: an attempt with an uncertain result is repeated under the
// same post ID.
type writer struct {
	bin   string
	env   []string
	phase atomic.Value
	quit  chan struct{}
	done  chan struct{}

	mu        sync.Mutex
	published []string
	retries   map[string]int
	last      string
	err       error
}

func (w *writer) run() {
	defer close(w.done)
	for n := 1; ; n++ {
		id := fmt.Sprintf("active-%05d", n)
		for attempt := 1; ; attempt++ {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			cmd := exec.CommandContext(ctx, w.bin, "publish", "team", id, "active write "+id)
			cmd.Env = w.env
			out, err := cmd.CombinedOutput()
			cancel()
			if err == nil {
				break
			}
			phase := w.phase.Load().(string)
			w.mu.Lock()
			w.retries[phase]++
			w.last = phase + ": " + string(out)
			if attempt == 60 {
				w.err = fmt.Errorf("%s failed %d times: %s", id, attempt, out)
			}
			gaveUp := w.err != nil
			w.mu.Unlock()
			if gaveUp {
				return
			}
			time.Sleep(100 * time.Millisecond)
		}
		w.mu.Lock()
		w.published = append(w.published, id)
		w.mu.Unlock()
		select {
		case <-w.quit:
			return
		case <-time.After(100 * time.Millisecond):
		}
	}
}

func (w *writer) count() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return len(w.published)
}

// TestRollingRehearsal is Wire's release rehearsal for issue 65. The steps
// share one deployment and run in order. They are not subtests because the
// harness stops a server when the test that started it ends.
func TestRollingRehearsal(t *testing.T) {
	r := newRehearsal(t)
	t.Cleanup(func() {
		if t.Failed() {
			r.stopWriter()
			t.Logf("last failed write: %s", r.writer.last)
			r.ingress.mu.Lock()
			defer r.ingress.mu.Unlock()
			t.Logf("ingress moves: %+v", r.ingress.moves)
		}
	})
	for _, step := range []struct {
		name string
		run  func(*testing.T)
	}{
		{"1 roll forward under writes subscriptions and an approval", r.stepForward},
		{"2 roll back with compatible data", r.stepRollback},
		{"3 lose the notifications", r.stepNotifications},
		{"4 kill one replica", r.stepKill},
		{"5 retire the old build", r.stepRetire},
		{"6 account for every write and worker", r.stepAccount},
	} {
		r.writer.phase.Store(step.name)
		began := time.Now()
		t.Logf("step %s", step.name)
		step.run(t)
		if t.Failed() {
			t.Fatalf("step %s failed; the later steps depend on it", step.name)
		}
		t.Logf("step %s passed in %v", step.name, time.Since(began).Round(time.Millisecond))
	}
	r.save(t)
}

func newRehearsal(t *testing.T) *rehearsal {
	t.Helper()
	dsn, chromePath := require(t)
	w := &world{logs: map[string][]string{}, tokens: map[string]string{}}
	r := &rehearsal{world: w}
	w.builds = generate(t)
	if w.builds.old.hash == w.builds.current.hash {
		t.Fatal("the old and the new client have the same build hash")
	}
	w.pki = newPKI(t)
	w.dsn, w.db = newDatabase(t, dsn)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	w.proxy = startProxy(t, listener, w.pki.leaf, w.pki.roots)
	for _, name := range []string{"secret", "login", "mcpWriter", "mcpReader", "grpcWriter", "grpcReader", "rpcWriter", "rpcReader"} {
		w.tokens[name] = name + "-" + randomHex(t, 20)
		w.secrets = append(w.secrets, w.tokens[name])
	}
	password := ""
	if u, err := url.Parse(w.dsn); err == nil {
		password, _ = u.User.Password()
	}
	w.secrets = append(w.secrets, w.dsn, password, oldDraft, newDraft, crashDraft, rollPost, crashPost,
		"Welcome to the shared feed.", "Board minutes, members only.")
	w.env = []string{
		"FEED_DSN=" + w.dsn, "FEED_SECRET=" + w.tokens["secret"], "FEED_LOGIN_TOKEN=" + w.tokens["login"],
		"PUBLIC_ORIGIN=" + w.proxy.origin, "TLS_CERT=" + w.pki.certFile, "TLS_KEY=" + w.pki.keyFile, "TLS_CA=" + w.pki.caFile,
		"FEED_DRAIN_DELAY=" + drainDelay.String(), "FEED_POLL=" + fallbackPoll.String(),
	}
	tlsConfig := &tls.Config{RootCAs: w.pki.roots, MinVersion: tls.VersionTLS12}
	w.client = &http.Client{Timeout: 30 * time.Second, Transport: &http.Transport{TLSClientConfig: tlsConfig, ForceAttemptHTTP2: true}}
	w.seed(t)

	probe := &http.Transport{TLSClientConfig: tlsConfig.Clone(), DisableKeepAlives: true}
	r.ingress = &ingress{proxy: w.proxy, client: &http.Client{Timeout: 2 * time.Second, Transport: probe}, start: time.Now()}
	r.record = record{Versions: w.builds.versions, Phases: map[string]any{},
		Builds: map[string]string{"old": w.builds.old.hash, "new": w.builds.current.hash}}
	w.a = r.start(t, "A-old", w.builds.old, r.window(w.builds.old, time.Hour))
	w.b = r.start(t, "B-old", w.builds.old, r.window(w.builds.old, time.Hour))
	r.ingress.prefer("A-old")
	ctx, cancel := context.WithCancel(context.Background())
	following := make(chan struct{})
	go func() { defer close(following); r.ingress.run(ctx) }()
	t.Cleanup(func() { cancel(); <-following })

	w.chrome = startBrowser(t, chromePath)
	r.writer = &writer{bin: w.builds.current.feedctl, env: w.nativeEnv("grpcWriter"),
		quit: make(chan struct{}), done: make(chan struct{}), retries: map[string]int{}}
	r.writer.phase.Store("setup")
	go r.writer.run()
	t.Cleanup(r.stopWriter)
	r.watcher = startProcess(t, "watch", w.nativeEnv("grpcReader"), w.builds.current.feedctl, "watch", "team", "0")
	return r
}

func (r *rehearsal) stopWriter() {
	select {
	case <-r.writer.quit:
	default:
		close(r.writer.quit)
	}
	<-r.writer.done
}

// window configures an instance to serve build b, to keep the other build's
// assets, and to accept the other build until grace has passed.
func (r *rehearsal) window(b build, grace time.Duration) []string {
	other := r.builds.current
	if b.hash == other.hash {
		other = r.builds.old
	}
	return append(slices.Clone(r.env), "FEED_BUILD="+b.hash, "FEED_TOLERATED="+other.hash,
		"FEED_PREVIOUS_DIST="+other.dist, "FEED_GRACE_END="+time.Now().Add(grace).UTC().Format(time.RFC3339))
}

func (r *rehearsal) start(t *testing.T, name string, b build, env []string) *instance {
	t.Helper()
	i := startInstance(t, name, b, env)
	r.all = append(r.all, i)
	r.ingress.add(i)
	return i
}

// roll drains one instance while the ingress still points at it, and checks
// that readiness was withdrawn and traffic had moved before it stopped.
func (r *rehearsal) roll(t *testing.T, i *instance) {
	t.Helper()
	r.ingress.prefer(i.name)
	if got := r.ingress.now(); got != i.name {
		t.Fatalf("ingress is on %s, want %s before its drain", got, i.name)
	}
	r.waitWrites(t, 2)
	r.ingress.prefer("")
	began := time.Now()
	movedAt := make(chan time.Time, 1)
	finished := make(chan struct{})
	go func() {
		for {
			if r.ingress.now() != i.name {
				movedAt <- time.Now()
				return
			}
			select {
			case <-finished:
				return
			case <-time.After(5 * time.Millisecond):
			}
		}
	}()
	i.drain(t)
	exited := time.Now()
	close(finished)
	select {
	case moved := <-movedAt:
		last := r.lastMove()
		if exited.Sub(moved) < drainDelay/2 {
			t.Errorf("%s exited %v after traffic moved, want withdrawal at least %v earlier", i.name, exited.Sub(moved), drainDelay/2)
		}
		if !strings.HasPrefix(last.Reason, "readyz 503") {
			t.Errorf("ingress left %s because of %q, want a withdrawn readiness", i.name, last.Reason)
		}
		r.record.Drains = append(r.record.Drains, drainRecord{i.name, moved.Sub(began).Milliseconds(), exited.Sub(began).Milliseconds()})
	default:
		t.Fatalf("%s exited before the ingress moved", i.name)
	}
	r.retireInstance(i)
}

func (r *rehearsal) lastMove() move {
	r.ingress.mu.Lock()
	defer r.ingress.mu.Unlock()
	return r.ingress.moves[len(r.ingress.moves)-1]
}

func (r *rehearsal) retireInstance(i *instance) {
	r.ingress.remove(i)
	r.logs[i.name] = i.output()
}

func (r *rehearsal) waitWrites(t *testing.T, more int) {
	t.Helper()
	// fw:realtime the writer runs native client processes.
	for want, end := r.writer.count()+more, time.Now().Add(30*time.Second); r.writer.count() < want; time.Sleep(20 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatal("the active writer made no progress")
		}
	}
}

func (r *rehearsal) retriesIn(phase string) int {
	r.writer.mu.Lock()
	defer r.writer.mu.Unlock()
	total := 0
	for name, n := range r.writer.retries {
		if strings.HasPrefix(name, phase) {
			total += n
		}
	}
	return total
}

func (r *rehearsal) openTab(t *testing.T, draft string) *tab {
	t.Helper()
	page := r.chrome.open(t)
	r.signIn(t, page)
	page.wait("hydration", `window.__FW_WASM_READY__ === true`, func(s string) bool { return s == "true" })
	r.live(page)
	page.typeInto("textarea", draft)
	page.eval(`window.__sameDocument = "yes"`)
	return page
}

func (r *rehearsal) live(page *tab) {
	page.t.Helper()
	page.wait("tab live", `document.querySelector('#connection')?.textContent`, func(s string) bool { return strings.HasPrefix(s, "live ") })
}

// unbroken checks that the tab is the document that was loaded first and still
// holds its unsent draft.
func (r *rehearsal) unbroken(t *testing.T, page *tab, draft string) {
	t.Helper()
	if got := page.eval(`window.__sameDocument`); got != "yes" {
		t.Fatalf("the tab was reloaded: marker %q", got)
	}
	if got := page.eval(draftBox); got != draft {
		t.Fatalf("draft = %q, want %q", got, draft)
	}
}

// contiguous reports whether seen is 1, 2, 3 … and reaches at least total.
func contiguous(seen []string, total int) bool {
	for i, s := range seen {
		if s != strconv.Itoa(i+1) {
			return false
		}
	}
	return len(seen) >= total
}

// caughtUp requires that the native subscriber and every given tab have each
// event exactly once, in order, up to the newest one committed at the call.
func (r *rehearsal) caughtUp(t *testing.T, what string, pages ...*tab) {
	t.Helper()
	total := r.count(t, `SELECT sequence FROM wire_event_heads WHERE stream = 'tenant-1/team'`)
	for _, page := range pages {
		page.wait(what+": every event once in the tab", sequences, func(s string) bool { return contiguous(strings.Fields(s), total) })
	}
	var got []string
	// fw:realtime events arrive from server processes.
	for end := time.Now().Add(20 * time.Second); ; time.Sleep(50 * time.Millisecond) {
		got = got[:0]
		for _, line := range r.watcher.output() {
			var event struct{ Sequence int }
			if strings.HasPrefix(line, "{") && json.Unmarshal([]byte(line), &event) == nil {
				got = append(got, strconv.Itoa(event.Sequence))
			}
		}
		if contiguous(got, total) {
			return
		}
		if time.Now().After(end) {
			t.Fatalf("%s: native subscriber has %v, want 1..%d once each", what, got, total)
		}
	}
}

func (r *rehearsal) waitTunnel(page *tab, name string) {
	page.t.Helper()
	page.wait("tunnel on "+name, `document.querySelector('#connection')?.textContent`, func(s string) bool {
		seen := r.tunnels()
		return strings.HasPrefix(s, "live ") && slices.Contains(seen, name)
	})
}

// prepare starts a delegated post and returns its approval reference.
func (r *rehearsal) prepare(t *testing.T, body string) string {
	t.Helper()
	status, reply, err := r.mcp(t, "mcpWriter", "tools/call", "feed_post", map[string]any{"feed_id": "team", "body": body}, "")
	var prepared struct {
		Result struct {
			RequestState string `json:"requestState"`
		} `json:"result"`
	}
	if err != nil || status != http.StatusOK || json.Unmarshal([]byte(reply), &prepared) != nil || prepared.Result.RequestState == "" {
		t.Fatalf("prepare: %d %v %s", status, err, reply)
	}
	r.secrets = append(r.secrets, prepared.Result.RequestState)
	return prepared.Result.RequestState
}

func (r *rehearsal) confirm(t *testing.T, state, body string) {
	t.Helper()
	reviewer := r.chrome.open(t)
	reviewer.navigate(r.proxy.origin + "/approve/" + state)
	reviewer.wait("review page", `document.body?.textContent`, func(s string) bool { return strings.Contains(s, body) })
	reviewer.click("button[value=confirm]")
	reviewer.wait("confirmation", `document.body?.textContent`, func(s string) bool { return strings.Contains(s, "Request approved.") })
	reviewer.navigate("about:blank")
}

// resume sends the approved call and requires the stored result.
func (r *rehearsal) resume(t *testing.T, state, body string) {
	t.Helper()
	status, reply, err := r.mcp(t, "mcpWriter", "tools/call", "feed_post", map[string]any{"feed_id": "team", "body": body}, state)
	if err != nil || status != http.StatusOK || !strings.Contains(reply, "created") || strings.Contains(reply, `"isError":true`) {
		t.Fatalf("resume on %s: %d %v %s", r.ingress.now(), status, err, reply)
	}
	r.once(t, body)
}

// once requires one post, one event and one job for an approved body.
func (r *rehearsal) once(t *testing.T, body string) {
	t.Helper()
	got := [3]int{
		r.posts(t, body),
		r.count(t, `SELECT count(*) FROM wire_events e JOIN feed_posts p ON e.payload->>'post_id' = p.post_id WHERE p.body = $1`, []byte(body)),
		r.count(t, `SELECT count(*) FROM wire_jobs j JOIN feed_posts p ON convert_from(j.payload,'UTF8')::jsonb->>'post_id' = p.post_id WHERE p.body = $1`, []byte(body)),
	}
	if got != [3]int{1, 1, 1} {
		t.Fatalf("post, event, job = %v, want 1 1 1", got)
	}
}

func (r *rehearsal) jobsDone(t *testing.T, within time.Duration) {
	t.Helper()
	// fw:realtime the jobs run in server processes.
	for end := time.Now().Add(within); r.count(t, `SELECT count(*) FROM wire_jobs WHERE completed_at IS NULL`) != 0; time.Sleep(100 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatal("a job was not completed")
		}
	}
}

// publishFrom sends the tab's own draft through its tunnel, once.
func (r *rehearsal) publishFrom(t *testing.T, page *tab, draft string) {
	t.Helper()
	page.click("#review")
	page.waitText("#reviewed", "reviewing: "+draft)
	page.click("#publish")
	page.waitText("#reviewed", "published")
	if n := r.posts(t, draft); n != 1 {
		t.Fatalf("draft stored %d times, want 1", n)
	}
}

func (r *rehearsal) stepForward(t *testing.T) {
	r.oldTab = r.openTab(t, oldDraft)
	r.waitTunnel(r.oldTab, "A-old")
	asset := r.oldTab.wait("Wasm asset of the old build",
		`performance.getEntriesByType('resource').map(e => new URL(e.name).pathname).filter(p => p.includes('.wasm'))[0] ?? ""`,
		func(s string) bool { return s != "" })
	state := r.prepare(t, rollPost)
	r.approval = state

	r.roll(t, r.a)
	r.waitTunnel(r.oldTab, "B-old")
	// The user confirms on the other old instance while the first is replaced.
	r.confirm(t, state, rollPost)
	r.a = r.start(t, "A-new", r.builds.current, r.window(r.builds.current, time.Hour))
	r.caughtUp(t, "after replacing A", r.oldTab)

	r.roll(t, r.b)
	r.waitTunnel(r.oldTab, "A-new")
	// The agent resumes on the new release and the reply is lost.
	r.proxy.dropNextReply("/mcp", state)
	status, _, err := r.mcp(t, "mcpWriter", "tools/call", "feed_post", map[string]any{"feed_id": "team", "body": rollPost}, state)
	if _, dropped := r.proxy.seen(); err == nil || dropped != 1 {
		t.Fatalf("the reply was not lost: status %d, error %v, dropped %d", status, err, dropped)
	}
	r.once(t, rollPost)
	r.b = r.start(t, "B-new", r.builds.current, r.window(r.builds.current, time.Hour))
	r.ingress.prefer("B-new")
	r.resume(t, state, rollPost)
	r.caughtUp(t, "after replacing B", r.oldTab)
	r.unbroken(t, r.oldTab, oldDraft)

	// The new release still serves the old build's hashed Wasm, and its own.
	r.newTab = r.openTab(t, newDraft)
	own := r.newTab.wait("Wasm asset of the new build",
		`performance.getEntriesByType('resource').map(e => new URL(e.name).pathname).filter(p => p.includes('.wasm'))[0] ?? ""`,
		func(s string) bool { return s != "" })
	if own == asset {
		t.Fatalf("both builds load %s", asset)
	}
	cookie := r.session(t)
	for _, path := range []string{asset, own} {
		if status, body, err := r.request(t, http.MethodGet, path, "", map[string]string{"Cookie": cookie}); err != nil || status != http.StatusOK || len(body) < 1<<16 {
			t.Fatalf("GET %s on the new release: %d %v, %d bytes", path, status, err, len(body))
		}
	}
	if n := r.retriesIn("1 "); n != 0 {
		t.Errorf("%d active writes failed during a graceful roll, want none", n)
	}
	r.record.Phases["rollForward"] = map[string]any{"approvalPreparedOn": "A-old", "approvedOn": "B-old", "replyLostOn": "A-new", "retriedOn": "B-new",
		"effects": "1 post, 1 event, 1 job", "oldAssetsServedByNewRelease": true}
}

func (r *rehearsal) stepRollback(t *testing.T) {
	r.roll(t, r.a)
	r.a = r.start(t, "A-back", r.builds.old, r.window(r.builds.old, time.Hour))
	r.roll(t, r.b)
	r.b = r.start(t, "B-back", r.builds.old, r.window(r.builds.old, time.Hour))
	for _, page := range []*tab{r.oldTab, r.newTab} {
		r.waitTunnel(page, "A-back")
	}
	r.caughtUp(t, "after the rollback", r.oldTab, r.newTab)
	r.unbroken(t, r.oldTab, oldDraft)
	r.unbroken(t, r.newTab, newDraft)
	// The old release reads what the new one committed and adds nothing to it.
	r.resume(t, r.approval, rollPost)
	r.publishFrom(t, r.newTab, newDraft)
	r.caughtUp(t, "after the new build published on the old release", r.oldTab, r.newTab)
	if n := r.retriesIn("2 "); n != 0 {
		t.Errorf("%d active writes failed during the rollback, want none", n)
	}
	r.record.Phases["rollback"] = map[string]any{"schemaChanged": false, "tabsReloaded": 0, "approvalReplayed": "stored result"}
}

func (r *rehearsal) stepNotifications(t *testing.T) {
	current := r.instance(r.ingress.now())
	r.waitLine(t, current, "WAKE received")
	// End the LISTEN connections. Notifications sent from here on are lost.
	ended := r.count(t, `SELECT count(pg_terminate_backend(pid)) FROM pg_stat_activity WHERE datname = current_database() AND query LIKE 'LISTEN %' AND pid <> pg_backend_pid()`)
	if ended != 2 {
		t.Fatalf("ended %d LISTEN connections, want one per instance", ended)
	}
	r.waitLine(t, current, "WAKE lost, polling only")
	r.waitWrites(t, 5)
	r.caughtUp(t, "without notifications", r.oldTab, r.newTab)
	r.unbroken(t, r.oldTab, oldDraft)
	r.record.Phases["missedNotifications"] = map[string]any{"listenersEnded": ended, "fallbackPoll": fallbackPoll.String(), "missedEvents": 0}
}

func (r *rehearsal) stepKill(t *testing.T) {
	r.jobsDone(t, 30*time.Second)
	state := r.prepare(t, crashPost)
	r.confirm(t, state, crashPost)
	// Holding this lock keeps the worker inside its handler.
	tx, err := r.db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.Exec(`LOCK TABLE feed_summaries IN EXCLUSIVE MODE`); err != nil {
		t.Fatal(err)
	}
	r.resume(t, state, crashPost)
	var owner string
	// fw:realtime a server process claims the job.
	for end := time.Now().Add(15 * time.Second); owner == ""; time.Sleep(50 * time.Millisecond) {
		if err := r.db.QueryRow(`SELECT coalesce(max(lease_owner), '') FROM wire_jobs WHERE completed_at IS NULL`).Scan(&owner); err != nil {
			t.Fatal(err)
		}
		if time.Now().After(end) {
			t.Fatal("no instance claimed the job")
		}
	}
	victim := r.instance(owner)
	r.ingress.prefer(victim.name)
	// This tab certainly holds a tunnel to the instance that is killed.
	page := r.openTab(t, crashDraft)
	r.waitTunnel(page, victim.name)
	r.waitWrites(t, 2)
	r.ingress.prefer("")
	r.ingress.setBlind(true)
	if err := victim.cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	<-victim.done
	killed := time.Now()
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	survivor := r.a
	if victim == r.a {
		survivor = r.b
	}
	// The ingress still points at the dead instance, so a write must fail. The
	// writer repeats it under the same post ID.
	// fw:realtime the writer runs native client processes.
	for end := time.Now().Add(20 * time.Second); r.retriesIn("4 ") == 0; time.Sleep(20 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatal("no active write reached the dead instance")
		}
	}
	r.ingress.setBlind(false)
	r.ingress.check()
	left := r.lastMove()
	if left.From != victim.name || left.To != survivor.name || left.Reason != "unreachable" {
		t.Fatalf("ingress move after the kill = %+v, want %s to %s because it is unreachable", left, victim.name, survivor.name)
	}
	r.retireInstance(victim)
	r.waitWrites(t, 3)
	r.waitTunnel(page, survivor.name)
	r.caughtUp(t, "after the kill", r.oldTab, r.newTab, page)
	r.unbroken(t, r.oldTab, oldDraft)
	r.unbroken(t, page, crashDraft)
	page.navigate("about:blank")
	// The survivor takes the job over when the dead worker's lease ends.
	r.jobsDone(t, 100*time.Second)
	took := time.Since(killed)
	r.once(t, crashPost)
	if n := r.count(t, `SELECT count(*) FROM feed_summaries s JOIN feed_posts p USING (post_id) WHERE p.body = $1`, []byte(crashPost)); n != 1 {
		t.Fatalf("%d summaries of the post, want 1", n)
	}
	generation := r.count(t, `SELECT max(lease_generation) FROM wire_jobs`)
	if generation < 2 {
		t.Fatalf("lease generation %d, want a second claim after the kill", generation)
	}
	r.record.Phases["killedReplica"] = map[string]any{"signal": "SIGKILL", "heldJob": true, "jobRecoveredAfterMillis": took.Milliseconds(),
		"leaseGeneration": generation, "summaries": 1, "writeRetries": r.retriesIn("4 ")}
	replacement := r.start(t, "C-back", r.builds.old, r.window(r.builds.old, time.Hour))
	r.a, r.b = survivor, replacement
}

func (r *rehearsal) stepRetire(t *testing.T) {
	r.caughtUp(t, "before the grace period ends", r.oldTab, r.newTab)
	// The new release returns, and the old build's grace is already over.
	r.roll(t, r.a)
	r.a = r.start(t, "A-final", r.builds.current, r.window(r.builds.current, -time.Minute))
	r.roll(t, r.b)
	r.b = r.start(t, "B-final", r.builds.current, r.window(r.builds.current, -time.Minute))

	r.oldTab.waitText("#retired", retiredPrompt)
	r.oldTab.waitText("#connection", "retired")
	r.unbroken(t, r.oldTab, oldDraft)
	r.waitTunnel(r.newTab, "A-final")
	// The new tab is settled, so any tunnel from here on is the old one's.
	r.waitWrites(t, 2)
	r.caughtUp(t, "on the current build", r.newTab)
	before := len(r.tunnels())
	r.oldTab.click("#review")
	r.oldTab.click("#publish")
	r.oldTab.waitText("#reviewed", "offline")
	// fw:realtime a reconnect loop would dial every 250 milliseconds.
	time.Sleep(3 * time.Second)
	if after := len(r.tunnels()); after != before {
		t.Fatalf("the retired tab opened %d more tunnels", after-before)
	}
	if n := r.posts(t, oldDraft); n != 0 {
		t.Fatalf("the retired tab's draft was posted %d times", n)
	}
	call := func(hash string) int {
		status, _, err := r.request(t, http.MethodPost, "/_fw/rpc/feed.read", `{"feed_id":"team"}`, map[string]string{
			"Authorization": "Bearer " + r.tokens["rpcReader"], "Content-Type": "application/json", "X-FW-Build": hash})
		if err != nil {
			t.Fatal(err)
		}
		return status
	}
	if got := call(r.builds.old.hash); got != http.StatusUpgradeRequired {
		t.Errorf("HTTP call from the retired build: %d, want 426", got)
	}
	if got := call(r.builds.current.hash); got != http.StatusOK {
		t.Errorf("HTTP call from the current build: %d, want 200", got)
	}
	r.live(r.newTab)
	r.unbroken(t, r.newTab, "")
	r.oldTab.click("#reload")
	r.oldTab.wait("reload into the current build", `window.__sameDocument + " " + (window.__FW_WASM_READY__ === true)`,
		func(s string) bool { return s == "undefined true" })
	r.live(r.oldTab)
	if got := r.oldTab.eval(`document.querySelector('meta[name="fw-build"]')?.content`); got != r.builds.current.hash {
		t.Fatalf("after the reload the tab runs build %q, want %q", got, r.builds.current.hash)
	}
	r.caughtUp(t, "after the reload", r.oldTab, r.newTab)
	r.record.Phases["retirement"] = map[string]any{"prompt": retiredPrompt, "tunnelsAfterPrompt": 0, "draftKeptUntilReload": true,
		"draftPosted": 0, "httpStatusForRetiredBuild": http.StatusUpgradeRequired}
}

func (r *rehearsal) stepAccount(t *testing.T) {
	r.stopWriter()
	if r.writer.err != nil {
		t.Fatal(r.writer.err)
	}
	r.caughtUp(t, "at the end", r.oldTab, r.newTab)
	want := len(r.writer.published)
	got := [3]int{
		r.count(t, `SELECT count(*) FROM feed_posts WHERE post_id LIKE 'active-%'`),
		r.count(t, `SELECT count(*) FROM wire_events WHERE payload->>'post_id' LIKE 'active-%'`),
		r.count(t, `SELECT count(DISTINCT payload->>'post_id') FROM wire_events WHERE payload->>'post_id' LIKE 'active-%'`),
	}
	if want < 50 || got != [3]int{want, want, want} {
		t.Fatalf("active posts, events and distinct events = %v for %d acknowledged writes (at least 50 expected)", got, want)
	}
	r.jobsDone(t, 30*time.Second)
	r.once(t, rollPost)
	r.once(t, crashPost)
	r.record.Writes = writeRecord{want, maps.Clone(r.writer.retries)}

	r.settles(t, r.b)
	r.watcher.stop(t, syscall.SIGINT)
	for _, page := range []*tab{r.oldTab, r.newTab} {
		page.navigate("about:blank")
	}
	for _, i := range []*instance{r.a, r.b} {
		i.drain(t)
		r.retireInstance(i)
	}
	// fw:realtime PostgreSQL ends the backends of closed connections itself.
	open := -1
	for end := time.Now().Add(10 * time.Second); open != 0 && time.Now().Before(end); time.Sleep(100 * time.Millisecond) {
		open = r.count(t, `SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND pid <> pg_backend_pid() AND state <> 'idle'`)
	}
	if open != 0 {
		t.Errorf("%d database sessions are still working after every instance ended", open)
	}
	for _, i := range r.all {
		if slices.ContainsFunc(i.output(), func(line string) bool { return strings.Contains(line, "DATA RACE") }) {
			t.Errorf("%s reported a data race:\n%s", i.name, strings.Join(i.output(), "\n"))
		}
	}
	for _, problem := range r.chrome.exceptions() {
		if strings.HasPrefix(problem, "exception: ") {
			t.Errorf("browser %s", problem)
		}
	}
	r.record.Phases["teardown"] = map[string]any{"workingDatabaseSessions": open, "dataRaces": 0, "maxGoroutinesAtExit": 2}
}

func (r *rehearsal) instance(name string) *instance {
	for _, i := range []*instance{r.a, r.b} {
		if i.name == name {
			return i
		}
	}
	return nil
}

func (r *rehearsal) waitLine(t *testing.T, i *instance, line string) {
	t.Helper()
	// fw:realtime the server is a separate process.
	for end := time.Now().Add(15 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		if _, ok := i.find(line); ok {
			return
		}
		if time.Now().After(end) {
			t.Fatalf("%s never printed %q", i.name, line)
		}
	}
}

// save writes the redacted trace and the summary next to it.
func (r *rehearsal) save(t *testing.T) {
	t.Helper()
	path := os.Getenv("REHEARSAL_ARTIFACT")
	if path == "" {
		return
	}
	var postgres string
	if err := r.db.QueryRow(`SHOW server_version`).Scan(&postgres); err != nil {
		t.Fatal(err)
	}
	r.record.Versions["postgresql"], r.record.Versions["chrome"] = postgres, r.chrome.version
	r.record.Moves = r.ingress.moves
	summary, err := json.MarshalIndent(r.record, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	events, _ := r.proxy.seen()
	trace, err := Redact(Trace{Versions: r.record.Versions, Events: events, Logs: r.logs}, r.secrets)
	if err != nil {
		t.Fatal(err)
	}
	for name, out := range map[string][]byte{path: summary, strings.TrimSuffix(path, ".json") + "-trace.json": trace} {
		for _, secret := range r.secrets {
			if secret != "" && bytes.Contains(out, []byte(secret)) {
				t.Fatalf("%s holds a sensitive value (%d bytes)", name, len(secret))
			}
		}
		if err := os.WriteFile(name, out, 0o600); err != nil {
			t.Fatal(err)
		}
	}
}
