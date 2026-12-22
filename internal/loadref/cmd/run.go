//go:build !js || !wasm

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/monstercameron/GoWebFrameWerks/rpc/grpcws"
	"github.com/monstercameron/GoWebFrameWire/internal/loadref"
)

// rawSample is one instance reading kept in the raw result.
type rawSample struct {
	AtMS       float64 `json:"at_ms"`
	PID        int     `json:"pid"`
	RSSKiB     int64   `json:"rss_kib"`
	HWMKiB     int64   `json:"vm_hwm_kib"`
	Goroutines int     `json:"goroutines"`
	QueueBytes int     `json:"queue_bytes"`
	QueuePeak  int     `json:"queue_peak_bytes"`
}

type bucket struct {
	LeMS  string `json:"le_ms"`
	Count int    `json:"count"`
}

type restartRec struct {
	ev    loadref.Restart
	sig   time.Time
	ready time.Time
}

type revocationResult struct {
	rev loadref.Revocation
	err error
}

type result struct {
	Schema                          string                 `json:"schema"`
	Started                         string                 `json:"started"`
	Ended                           string                 `json:"ended"`
	DurationPlanned                 string                 `json:"duration_planned"`
	DurationMeasured                string                 `json:"duration_measured"`
	ConnectionsPerInstance          int                    `json:"connections_per_instance"`
	StreamsPerConnection            int                    `json:"streams_per_connection"`
	RevocableConnectionsPerInstance int                    `json:"revocable_connections_per_instance"`
	Host                            hostInfo               `json:"host"`
	LoadAverageStart                string                 `json:"load_average_start"`
	LoadAverageEnd                  string                 `json:"load_average_end"`
	TimingsContended                bool                   `json:"timings_contended"`
	Reference                       bool                   `json:"reference"`
	ReferenceReasons                []string               `json:"reference_reasons"`
	Pass                            bool                   `json:"pass"`
	Messages                        uint64                 `json:"messages"`
	Failures                        uint64                 `json:"failures"`
	AdmissionRejections             uint64                 `json:"admission_rejections"`
	StartupSteady                   loadref.Latency        `json:"startup_steady"`
	StartupReconnect                loadref.Latency        `json:"startup_reconnect"`
	Checks                          []loadref.Check        `json:"checks"`
	Evidence                        loadref.Evidence       `json:"evidence"`
	UnaryHistogram                  []bucket               `json:"unary_histogram_ms"`
	UnplannedSamples                []string               `json:"unplanned_error_samples"`
	Samples                         map[string][]rawSample `json:"samples"`
}

// run is the parent: it supervises two instances, drives the load and writes the result.
func run() error {
	if runtime.GOOS != "linux" {
		return errors.New("loadref requires Linux /proc process counters")
	}
	duration := 2 * time.Minute
	if raw := os.Getenv("WIRE_LOADREF_DURATION"); raw != "" {
		d, err := time.ParseDuration(raw)
		if err != nil || d < 30*time.Second {
			return fmt.Errorf("invalid WIRE_LOADREF_DURATION %q (minimum 30s)", raw)
		}
		duration = d
	}
	connections := loadref.ConnectionsPerInstance
	if raw := os.Getenv("WIRE_LOADREF_CONNECTIONS"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 1 {
			return fmt.Errorf("invalid WIRE_LOADREF_CONNECTIONS %q", raw)
		}
		connections = n
	}
	requireReference := os.Getenv("WIRE_LOADREF_REQUIRE_REFERENCE") == "1"
	resultsPath := os.Getenv("WIRE_LOADREF_RESULTS")
	self, err := os.Executable()
	if err != nil {
		return err
	}
	repo, err := os.Getwd()
	if err != nil {
		return err
	}
	started := time.Now()
	host := readHost(repo)
	loadStart := loadAverage()
	if commit := os.Getenv("WIRE_LOADREF_COMMIT"); commit != "" {
		host.Commit = commit
	}

	metricsClient := &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{MaxIdleConnsPerHost: 1}}
	instances := []*instance{{name: "instance-a", index: 0, prefix: "a"}, {name: "instance-b", index: 1, prefix: "b"}}
	defer func() {
		for _, in := range instances {
			in.kill()
		}
	}()
	for _, in := range instances {
		if in.wirePort, err = freePort(); err != nil {
			return err
		}
		if in.metricsPort, err = freePort(); err != nil {
			return err
		}
		in.phases = make(chan phaseReport, 4)
		if err := in.start(self); err != nil {
			return fmt.Errorf("%s: %w", in.name, err)
		}
		if err := waitReady(metricsClient, in.metricsPort); err != nil {
			return fmt.Errorf("%s: %w", in.name, err)
		}
		snap, err := fetchMetrics(metricsClient, in.metricsPort)
		if err != nil {
			return err
		}
		in.baseline = snap.Goroutines
		in.available.Store(true)
	}

	proxyPort, err := freePort()
	if err != nil {
		return err
	}
	proxy, err := startProxy(instances, proxyPort)
	if err != nil {
		return err
	}
	defer proxy.Close()
	origin := fmt.Sprintf("http://127.0.0.1:%d", proxyPort)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	rs := &runState{ctx: ctx, col: &collector{}, churnEvery: 20 * time.Second, interval: time.Second}

	frames := make([]loadref.FrameProbe, 0, len(instances))
	for _, in := range instances {
		frames = append(frames, frameProbe(ctx, in.name, in.wsURL(proxyPort, false), origin))
	}

	deadlines := make([]loadref.DeadlineProbe, 0, len(instances))
	for _, in := range instances {
		deadlines = append(deadlines, deadlineProbe(ctx, in.name, in.wsURL(proxyPort, false), origin))
	}
	// The first restart comes halfway through the run. Skip the idle probe when
	// that would cut it off; the evaluation then reports both rows as missing.
	var idles []loadref.IdleProbe
	idleDone := make(chan struct{})
	if duration/2 > idleProbeTime {
		idles = make([]loadref.IdleProbe, len(instances))
	}
	go func() {
		defer close(idleDone)
		var wg sync.WaitGroup
		for i := range idles {
			in := instances[i]
			wg.Go(func() { idles[i] = idleProbe(ctx, in.name, in.wsURL(proxyPort, false), origin) })
		}
		wg.Wait()
	}()

	var revocable []*slot
	for _, in := range instances {
		for c := 0; c < connections; c++ {
			cn := &conn{inst: in, url: in.wsURL(proxyPort, false), origin: origin}
			for j := 0; j < loadref.StreamsPerConnection; j++ {
				kind := kindFast
				if c == 0 && j == 0 {
					kind = kindStall
				}
				rs.slots = append(rs.slots, &slot{kind: kind, conn: cn, inst: in, rs: rs})
			}
		}
		for c := 0; c < revocableConn; c++ {
			cn := &conn{inst: in, url: in.wsURL(proxyPort, true), origin: origin, revocable: true}
			s := &slot{kind: kindRevocable, conn: cn, inst: in, rs: rs}
			rs.slots = append(rs.slots, s)
			revocable = append(revocable, s)
		}
	}
	for _, s := range rs.slots {
		rs.wg.Add(1)
		go s.loop()
	}

	sam := newSampler(instances, metricsClient, rs, started)
	samplerCtx, stopSampler := context.WithCancel(context.Background())
	defer stopSampler()
	for _, in := range instances {
		go sam.run(samplerCtx, in)
	}

	// Ramp: every slot must open once before the measured window starts.
	total := int64(len(rs.slots))
	rampDeadline := time.Now().Add(120 * time.Second)
	for rs.opened.Load() < total && time.Now().Before(rampDeadline) {
		time.Sleep(100 * time.Millisecond)
	}
	var missing []loadref.Missing
	if rs.opened.Load() < total {
		missing = append(missing, loadref.Missing{ID: "ramp", Area: "connection and stream ramp", Reason: fmt.Sprintf("%d of %d slots opened before the deadline", rs.opened.Load(), total)})
	}
	// Workload connections and admitted streams per instance, excluding the
	// separate revocable grant connections and streams.
	streams := make([]int, len(instances))
	conns := make([]int, len(instances))
	for _, in := range instances {
		seen := map[*conn]bool{}
		for _, s := range rs.slots {
			if s.kind == kindRevocable || s.inst != in {
				continue
			}
			if !seen[s.conn] {
				seen[s.conn] = true
				if s.conn.active() {
					conns[in.index]++
				}
			}
			if s.open.Load() {
				streams[in.index]++
			}
		}
	}

	steady := time.Now()
	rs.stallStart.Store(steady.Add(duration / 20).UnixNano())
	rs.stallEnd.Store(steady.Add(duration * 2 / 5).UnixNano())
	rs.col.measuring.Store(true)
	sam.setSteady(steady)

	revCh := make(chan revocationResult, 1)
	go func() {
		sleepCtx(ctx, time.Until(steady.Add(duration*3/10)))
		rev, err := rs.revoke(instances, metricsClient, revocable)
		revCh <- revocationResult{rev: rev, err: err}
	}()
	var restarts []*restartRec
	var restartErr error
	restartDone := make(chan struct{})
	go func() {
		defer close(restartDone)
		sleepCtx(ctx, time.Until(steady.Add(duration/2)))
		for i, in := range instances {
			if i == 1 {
				sleepCtx(ctx, time.Until(steady.Add(duration*7/10)))
			}
			rec, err := rs.restart(self, in, metricsClient)
			if rec != nil {
				restarts = append(restarts, rec)
			}
			if err != nil {
				restartErr = fmt.Errorf("restart %s: %w", in.name, err)
				return
			}
		}
	}()

	sleepCtx(ctx, time.Until(steady.Add(duration)))
	rs.col.measuring.Store(false)
	measured := time.Since(steady)
	<-restartDone
	if restartErr != nil {
		missing = append(missing, loadref.Missing{ID: "rolling_restart", Area: "rolling restart", Reason: restartErr.Error()})
	}
	rev := <-revCh
	var revPtr *loadref.Revocation
	if rev.err != nil {
		missing = append(missing, loadref.Missing{ID: "revocation", Area: "revocation to last delivery", Reason: rev.err.Error()})
	} else {
		r := rev.rev
		revPtr = &r
	}

	<-idleDone

	// Clients close; the instances must return to baseline and release queues.
	cancel()
	for _, s := range rs.slots {
		s.conn.closeClient()
	}
	waitDone := make(chan struct{})
	go func() { rs.wg.Wait(); close(waitDone) }()
	select {
	case <-waitDone:
	case <-time.After(60 * time.Second):
		missing = append(missing, loadref.Missing{ID: "client_shutdown", Area: "client shutdown", Reason: "client goroutines did not join within 60s"})
	}
	stopSampler()
	goroutines, queues := settle(metricsClient, instances)

	rs.col.mu.Lock()
	unary := rs.col.unary
	startup := rs.col.startup
	startupSteady, startupReconnect := rs.col.startupSteady, rs.col.startupReconnect
	rs.col.mu.Unlock()
	ev := loadref.Evidence{
		Connections:     conns,
		Streams:         streams,
		Frame:           frames,
		Deadlines:       deadlines,
		Idle:            idles,
		Unary:           loadref.Summarize(unary, rs.col.failures.Load()),
		Startup:         loadref.Summarize(startup, rs.col.rejects.Load()),
		Revocation:      revPtr,
		Goroutines:      goroutines,
		UnplannedErrors: rs.col.unplanned.Load(),
	}
	for _, in := range instances {
		points := sam.points(in.index)
		cpu, err := loadref.CPUFromPoints(points, userHZ, allocVCPUs)
		if err != nil {
			missing = append(missing, loadref.Missing{ID: "cpu", Area: "CPU percent of allocation", Reason: fmt.Sprintf("%s: %v", in.name, err)})
			continue
		}
		cpu.Instance = in.name
		ev.CPU = append(ev.CPU, cpu)
		hwm, peak := sam.peaks(in.index)
		ev.MemoryPeakKiB = append(ev.MemoryPeakKiB, hwm)
		ev.QueuePeakBytes = append(ev.QueuePeakBytes, peak)
		ev.QueueFinalBytes = append(ev.QueueFinalBytes, queues[in.index])
	}
	if len(ev.CPU) != len(instances) {
		ev.CPU = nil
	}
	if len(ev.MemoryPeakKiB) != len(instances) {
		ev.MemoryPeakKiB = nil
	}
	ev.Stalls = rs.stallEvidence(instances, unary, queues, ev.QueuePeakBytes)
	ev.Restarts = aggregateRestarts(restarts, rs.slots)
	ev.Missing = append(missing, deferredMissing()...)

	checks := loadref.Evaluate(ev)
	ok, reasons := loadref.Reference(host.OS, host.Arch, host.LogicalCPUs, measured)
	if connections != loadref.ConnectionsPerInstance {
		ok = false
		reasons = append(reasons, fmt.Sprintf("%d connections per instance, not %d", connections, loadref.ConnectionsPerInstance))
	}
	if host.CommitDirty {
		ok = false
		reasons = append(reasons, "working tree has uncommitted changes")
	}
	loadEnd := loadAverage()
	// Latency and throughput are contended when the host was busy at either
	// end of the run. The figures are still recorded, not adjusted.
	contended := loadOneMinute(loadStart) > float64(host.LogicalCPUs) || loadOneMinute(loadEnd) > float64(host.LogicalCPUs)
	if contended {
		reasons = append(reasons, "host load exceeded its logical CPU count; timings are contended")
		ok = false
	}
	pass := loadref.Passed(checks)
	res := result{
		Schema:                          "wire-loadref/v4",
		Started:                         started.UTC().Format(time.RFC3339Nano),
		Ended:                           time.Now().UTC().Format(time.RFC3339Nano),
		DurationPlanned:                 duration.String(),
		DurationMeasured:                measured.String(),
		ConnectionsPerInstance:          connections,
		StreamsPerConnection:            loadref.StreamsPerConnection,
		RevocableConnectionsPerInstance: revocableConn,
		Host:                            host,
		LoadAverageStart:                loadStart,
		LoadAverageEnd:                  loadEnd,
		TimingsContended:                contended,
		Reference:                       ok,
		ReferenceReasons:                reasons,
		Pass:                            pass && ok,
		Messages:                        rs.col.messages.Load(),
		Failures:                        rs.col.failures.Load(),
		AdmissionRejections:             rs.col.rejects.Load(),
		StartupSteady:                   loadref.Summarize(startupSteady, 0),
		StartupReconnect:                loadref.Summarize(startupReconnect, 0),
		Checks:                          checks,
		Evidence:                        ev,
		UnaryHistogram:                  histogram(unary),
		UnplannedSamples:                rs.col.unplannedSnapshot(),
		Samples:                         sam.raw(instances),
	}
	if err := writeResult(res, resultsPath); err != nil {
		return err
	}
	if requireReference && !res.Pass {
		return fmt.Errorf("full-reference run failed: pass=%v reference=%v (%s)", pass, ok, strings.Join(reasons, "; "))
	}
	return nil
}

func deferredMissing() []loadref.Missing {
	return []loadref.Missing{
		{ID: "queue_per_stream_socket", Area: "queued data per stream and per socket", Reason: "the public Werks QueueBudget reports only the app-wide peak and rejections; per-stream and per-socket high-water marks are not exported"},
		{ID: "revocation_lease", Area: "revocation lease and fallback refresh", Reason: "the fixture has no authority lease; revocation is driven by RevokeSession with notifications intact, so lease expiry is untested"},
		{ID: "outbox_retention", Area: "outbox retention", Reason: "the fixture has no outbox or PostgreSQL authority"},
		{ID: "job_lease", Area: "job lease", Reason: "the fixture has no job workers"},
		{ID: "retry_replay", Area: "retry and replay", Reason: "the fixture has no replayable write operations"},
		{ID: "old_build_grace", Area: "old-build grace", Reason: "the fixture serves a single build; no mixed-version rollout"},
		{ID: "render_admission", Area: "render admission", Reason: "the fixture serves no render routes"},
		{ID: "render_latency", Area: "render latency", Reason: "the fixture serves no render routes"},
		{ID: "postgres_recovery", Area: "recovery after a 30 s PostgreSQL interruption", Reason: "the fixture has no PostgreSQL authority. A SQL driver would enter the root module's go.mod, which internal/loadref must not do, and a psql subprocess would not exercise Wire"},
	}
}

func histogram(samples []time.Duration) []bucket {
	edges := []float64{1, 2, 5, 10, 20, 50, 100, 200, 500, 1000, 2000}
	counts := make([]int, len(edges)+1)
	for _, d := range samples {
		v := float64(d) / float64(time.Millisecond)
		i := 0
		for i < len(edges) && v > edges[i] {
			i++
		}
		counts[i]++
	}
	out := make([]bucket, 0, len(counts))
	for i, c := range counts {
		le := "+Inf"
		if i < len(edges) {
			le = strconv.FormatFloat(edges[i], 'f', -1, 64)
		}
		out = append(out, bucket{LeMS: le, Count: c})
	}
	return out
}

func writeResult(res result, path string) error {
	raw, err := json.MarshalIndent(res, "", "  ")
	if err != nil {
		return err
	}
	raw = append(raw, '\n')
	if path != "" {
		if err := os.WriteFile(path, raw, 0o600); err != nil {
			return err
		}
	}
	fmt.Printf("%s", raw)
	return nil
}

// startProxy routes /<x>/ to instance x with the standard grant and /<x>r/ with the revocable grant.
func startProxy(instances []*instance, port int) (*http.Server, error) {
	mux := http.NewServeMux()
	for _, in := range instances {
		in := in
		target := &url.URL{Scheme: "http", Host: net.JoinHostPort("127.0.0.1", strconv.Itoa(in.wirePort))}
		rp := httputil.NewSingleHostReverseProxy(target)
		rp.ErrorHandler = func(w http.ResponseWriter, _ *http.Request, _ error) {
			http.Error(w, "upstream unavailable", http.StatusBadGateway)
		}
		for _, route := range []struct{ prefix, auth string }{{in.prefix, standardBearer}, {in.prefix + "r", revocableBearer}} {
			route := route
			mux.Handle("/"+route.prefix+"/", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if !in.available.Load() {
					http.Error(w, "instance unavailable", http.StatusServiceUnavailable)
					return
				}
				r.URL.Path = strings.TrimPrefix(r.URL.Path, "/"+route.prefix)
				r.Header.Set("Authorization", route.auth)
				rp.ServeHTTP(w, r)
			}))
		}
	}
	ln, err := net.Listen("tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(port)))
	if err != nil {
		return nil, err
	}
	srv := &http.Server{Handler: mux}
	go func() { _ = srv.Serve(ln) }()
	return srv, nil
}

// frameProbe sends a payload at the limit and one byte over it on a separate connection.
func frameProbe(ctx context.Context, name, wsURL, origin string) loadref.FrameProbe {
	out := loadref.FrameProbe{Instance: name}
	cl, err := grpcws.Dial(ctx, wsURL, grpcws.WithOrigin(origin), grpcws.WithMaxMessageBytes(loadref.FrameLimitBytes+1024))
	if err != nil {
		out.Detail = "dial: " + err.Error()
		return out
	}
	defer cl.Close()
	m, err := grpcws.NewMethod(method, grpcws.BidiStreamMode, rawCodec{}, rawCodec{})
	if err != nil {
		out.Detail = err.Error()
		return out
	}
	exchange := func(size int) ([]byte, error) {
		s, err := grpcws.OpenBidiStreamMethod(ctx, cl, m)
		if err != nil {
			return nil, err
		}
		defer s.Close()
		payload := bytes.Repeat([]byte{'a'}, size)
		if err := s.Send(payload); err != nil {
			return nil, err
		}
		return s.Recv()
	}
	got, err := exchange(loadref.FrameLimitBytes)
	out.AcceptedAtLimit = err == nil && len(got) == loadref.FrameLimitBytes
	out.Detail = fmt.Sprintf("at limit: received %d bytes, err=%v", len(got), err)

	// Diagnostic: the largest payload whose LPM frame is exactly the limit.
	gotDiag, errDiag := exchange(loadref.FrameLimitBytes - 5)
	out.Detail += fmt.Sprintf("; LPM at limit: received %d bytes, err=%v", len(gotDiag), errDiag)

	got, err = exchange(loadref.FrameLimitBytes + 1)
	out.RejectedAbove = err != nil
	if err != nil {
		// The proxy's own ResourceExhausted errors are tunnel rejections. Only a
		// status carrying the fixture backend's message came from the service.
		out.RejectedBy = "tunnel"
		if st, ok := grpcws.FromError(err); ok && strings.Contains(st.Message, "upstream service") {
			out.RejectedBy = "upstream"
		}
	}
	out.Detail += fmt.Sprintf("; above limit: received %d bytes, err=%v", len(got), err)
	return out
}

// revoke commits the revocation to every instance and measures how long
// revocable streams keep delivering after the commit.
func (rs *runState) revoke(instances []*instance, client *http.Client, revocable []*slot) (loadref.Revocation, error) {
	t0 := time.Now()
	rs.revokeAt.Store(t0.UnixNano())
	for _, in := range instances {
		resp, err := client.Post("http://127.0.0.1:"+strconv.Itoa(in.metricsPort)+"/admin/revoke", "application/json", nil)
		if err != nil {
			return loadref.Revocation{}, err
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusNoContent {
			return loadref.Revocation{}, fmt.Errorf("%s revoke status %d", in.name, resp.StatusCode)
		}
	}
	sleepCtx(rs.ctx, time.Until(t0.Add(revokeObserve)))
	out := loadref.Revocation{Streams: len(revocable)}
	var worst time.Duration
	for _, s := range revocable {
		if s.stopped.Load() {
			out.StreamsStopped++
		}
		last := s.lastRecv.Load()
		if last == 0 {
			continue
		}
		at := time.Unix(0, last)
		if at.After(t0) {
			d := at.Sub(t0)
			worst = max(worst, d)
			if d > 5*time.Second {
				out.StillDeliveringAt5s++
			}
		}
	}
	out.CommitToLastDeliveryMS = float64(worst) / float64(time.Millisecond)
	return out, nil
}

// restart performs one rolling restart: withdraw, drain, join, relaunch, and wait ready.
func (rs *runState) restart(self string, in *instance, client *http.Client) (*restartRec, error) {
	rec := &restartRec{ev: loadref.Restart{Instance: in.name}}
	in.restarting.Store(true)
	defer in.restarting.Store(false)
	rec.ev.ClientsActive = rs.clientsFor(in)
	sig := time.Now()
	withdrawn := make(chan time.Time, 1)
	go func() {
		for time.Since(sig) < 60*time.Second {
			resp, err := client.Get("http://127.0.0.1:" + strconv.Itoa(in.metricsPort) + "/ready")
			if err == nil {
				resp.Body.Close()
			}
			if err != nil || resp.StatusCode != http.StatusNoContent {
				withdrawn <- time.Now()
				return
			}
			time.Sleep(5 * time.Millisecond)
		}
	}()
	in.mu.Lock()
	cmd := in.cmd
	in.mu.Unlock()
	if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
		return rec, err
	}
	var wd time.Time
	select {
	case wd = <-withdrawn:
	case <-time.After(60 * time.Second):
		return rec, errors.New("readiness did not withdraw within 60s")
	}
	in.available.Store(false)
	rec.ev.IngressWithdrawalMS = ms(wd.Sub(sig))
	var rep phaseReport
	select {
	case rep = <-in.phases:
	case <-time.After(120 * time.Second):
		return rec, errors.New("no phase report from instance")
	}
	select {
	case <-in.exited():
	case <-time.After(30 * time.Second):
		return rec, errors.New("instance did not exit")
	}
	rec.ev.StreamsOpenAtExit = rs.openFor(in)
	rec.ev.ChildWithdrawalMS = rep.WithdrawalMS
	rec.ev.DrainMS = rep.DrainMS
	rec.ev.DrainDeadlineReached = rep.DrainDeadlineReached
	rec.ev.JoinMS = rep.JoinMS
	rec.ev.TotalMS = ms(time.Since(sig))
	rec.ev.ExitMS = rec.ev.TotalMS
	if err := in.start(self); err != nil {
		return rec, err
	}
	if err := waitReady(client, in.metricsPort); err != nil {
		return rec, err
	}
	snap, err := fetchMetrics(client, in.metricsPort)
	if err != nil {
		return rec, err
	}
	in.baseline = snap.Goroutines
	rec.ready = time.Now()
	rec.sig = sig
	rec.ev.ReadyMS = ms(rec.ready.Sub(sig))
	in.available.Store(true)
	// A client notices the lost socket at its next message. Until then it is not
	// pending, and once restarting is false it would reopen as routine churn and
	// never count as affected. Give each one a full interval first.
	sleepCtx(rs.ctx, rs.interval+rs.interval/4)
	// Affected clients must resume before the restart counts as complete.
	resumeDeadline := time.Now().Add(90 * time.Second)
	for rs.pendingFor(in) > 0 && time.Now().Before(resumeDeadline) {
		time.Sleep(50 * time.Millisecond)
	}
	return rec, nil
}

// clientsFor counts the instance's workload slots, the clients it serves.
func (rs *runState) clientsFor(in *instance) int {
	n := 0
	for _, s := range rs.slots {
		if s.kind != kindRevocable && s.inst == in {
			n++
		}
	}
	return n
}

// openFor counts the instance's workload streams still marked open.
func (rs *runState) openFor(in *instance) int {
	n := 0
	for _, s := range rs.slots {
		if s.kind != kindRevocable && s.inst == in && s.open.Load() {
			n++
		}
	}
	return n
}

// pendingFor counts the instance's slots that have not yet resumed after a failure.
func (rs *runState) pendingFor(in *instance) int {
	n := 0
	for _, s := range rs.slots {
		if s.kind == kindRevocable || s.inst != in {
			continue
		}
		s.mu.Lock()
		if !s.pending.IsZero() {
			n++
		}
		s.mu.Unlock()
	}
	return n
}

// aggregateRestarts counts the clients of each restarted instance that were
// disrupted in the restart window and whether each one resumed.
func aggregateRestarts(recs []*restartRec, slots []*slot) []loadref.Restart {
	var out []loadref.Restart
	for _, rec := range recs {
		var durs []time.Duration
		affected, recovered := 0, 0
		windowEnd := rec.ready.Add(5 * time.Second)
		for _, s := range slots {
			if s.kind == kindRevocable || s.inst.name != rec.ev.Instance {
				continue
			}
			s.mu.Lock()
			hit, done := false, false
			for _, e := range s.events {
				if e.failedAt.Before(rec.sig) || e.failedAt.After(windowEnd) {
					continue
				}
				hit, done = true, true
				durs = append(durs, e.recoveredAt.Sub(e.failedAt))
			}
			if !s.pending.IsZero() && !s.pending.Before(rec.sig) && !s.pending.After(windowEnd) {
				hit, done = true, false
			}
			s.mu.Unlock()
			if hit {
				affected++
			}
			if hit && done {
				recovered++
			}
		}
		r := rec.ev
		r.ClientsAffected = affected
		r.ClientsRecovered = recovered
		if len(durs) > 0 {
			sortDurs(durs)
			r.RecoveryP50MS = ms(loadref.Percentile(durs, .50))
			r.RecoveryMaxMS = ms(durs[len(durs)-1])
		}
		out = append(out, r)
	}
	return out
}

func sortDurs(d []time.Duration) {
	for i := 1; i < len(d); i++ {
		for j := i; j > 0 && d[j] < d[j-1]; j-- {
			d[j], d[j-1] = d[j-1], d[j]
		}
	}
}

// stallEvidence reports the stalled-reader outcome and fast-reader tails around it.
func (rs *runState) stallEvidence(instances []*instance, _ []time.Duration, queues []int, peaks []int) []loadref.Stall {
	rs.stallMu.Lock()
	info := rs.stallInfo
	rs.stallMu.Unlock()
	rs.col.mu.Lock()
	defer rs.col.mu.Unlock()
	var out []loadref.Stall
	for _, in := range instances {
		i := in.index
		during := loadref.Summarize(rs.col.stallDur[i], 0)
		after := loadref.Summarize(rs.col.stallAfter[i], 0)
		out = append(out, loadref.Stall{
			Instance:        in.name,
			ResetDuringStal: info[i].reset,
			FastP99MSDuring: during.P99MS,
			FastP99MSAfter:  after.P99MS,
			QueuePeakBytes:  peaks[i],
			QueueFinalBytes: queues[i],
		})
	}
	return out
}

// settle waits for each instance to return to its goroutine baseline and an empty queue.
func settle(client *http.Client, instances []*instance) ([]loadref.Goroutines, []int) {
	gs := make([]loadref.Goroutines, len(instances))
	queues := make([]int, len(instances))
	for i, in := range instances {
		start := time.Now()
		gs[i] = loadref.Goroutines{Instance: in.name, Baseline: in.baseline, ProcessPID: int(in.pid.Load())}
		for {
			snap, err := fetchMetrics(client, in.metricsPort)
			if err == nil {
				gs[i].Final = snap.Goroutines
				queues[i] = snap.QueueBytes
				if snap.Goroutines <= in.baseline && snap.QueueBytes == 0 {
					gs[i].Returned = true
					gs[i].SettledMS = ms(time.Since(start))
					break
				}
			}
			if time.Since(start) > settleLimit {
				gs[i].SettledMS = ms(time.Since(start))
				break
			}
			time.Sleep(500 * time.Millisecond)
		}
	}
	return gs, queues
}

// sampler records /proc and instance counters once per second.
type sampler struct {
	client    *http.Client
	rs        *runState
	start     time.Time
	mu        sync.Mutex
	steady    time.Time
	samples   [2][]rawSample
	cpuPts    [2][]loadref.CPUPoint
	hwm       [2]int64
	queuePeak [2]int
}

func newSampler(_ []*instance, client *http.Client, rs *runState, start time.Time) *sampler {
	return &sampler{client: client, rs: rs, start: start}
}

func (s *sampler) setSteady(t time.Time) {
	s.mu.Lock()
	s.steady = t
	s.mu.Unlock()
}

func (s *sampler) run(ctx context.Context, in *instance) {
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
		if in.restarting.Load() {
			continue
		}
		pid := int(in.pid.Load())
		ps, err := readProc(pid)
		if err != nil {
			continue
		}
		snap, err := fetchMetrics(s.client, in.metricsPort)
		if err != nil {
			continue
		}
		now := time.Now()
		at := now.Sub(s.start)
		s.mu.Lock()
		i := in.index
		s.samples[i] = append(s.samples[i], rawSample{AtMS: ms(at), PID: pid, RSSKiB: ps.RSSKiB, HWMKiB: ps.HWMKiB, Goroutines: snap.Goroutines, QueueBytes: snap.QueueBytes, QueuePeak: snap.QueuePeakBytes})
		if s.rs.col.measuring.Load() {
			s.cpuPts[i] = append(s.cpuPts[i], loadref.CPUPoint{At: at, PID: pid, Ticks: ps.Ticks})
		}
		s.hwm[i] = max(s.hwm[i], ps.HWMKiB)
		s.queuePeak[i] = max(s.queuePeak[i], snap.QueuePeakBytes)
		s.mu.Unlock()
	}
}

func (s *sampler) points(i int) []loadref.CPUPoint {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]loadref.CPUPoint(nil), s.cpuPts[i]...)
}

func (s *sampler) peaks(i int) (int64, int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.hwm[i], s.queuePeak[i]
}

func (s *sampler) raw(instances []*instance) map[string][]rawSample {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := map[string][]rawSample{}
	for _, in := range instances {
		out[in.name] = append([]rawSample(nil), s.samples[in.index]...)
	}
	return out
}

// kill stops an instance process if it is still running.
func (in *instance) kill() {
	in.mu.Lock()
	cmd, exit := in.cmd, in.exitCh
	in.mu.Unlock()
	if cmd == nil || cmd.Process == nil {
		return
	}
	select {
	case <-exit:
		return
	default:
	}
	_ = cmd.Process.Kill()
	<-exit
}

// closeClient closes the connection's client once.
func (c *conn) closeClient() {
	c.mu.Lock()
	cl := c.client
	c.client = nil
	c.mu.Unlock()
	if cl != nil {
		_ = cl.Close()
	}
}

func (c *collector) unplannedSnapshot() []string {
	c.unplannedMu.Lock()
	defer c.unplannedMu.Unlock()
	return append([]string(nil), c.unplannedSamples...)
}

// loadAverage returns /proc/loadavg verbatim, or "unknown".
func loadAverage() string {
	raw, err := os.ReadFile("/proc/loadavg")
	if err != nil {
		return "unknown"
	}
	return strings.TrimSpace(string(raw))
}

// loadOneMinute parses the 1-minute load from a /proc/loadavg line; it
// returns +Inf when the value is unknown so that the run is marked contended.
func loadOneMinute(line string) float64 {
	fields := strings.Fields(line)
	if len(fields) == 0 {
		return math.Inf(1)
	}
	v, err := strconv.ParseFloat(fields[0], 64)
	if err != nil {
		return math.Inf(1)
	}
	return v
}
