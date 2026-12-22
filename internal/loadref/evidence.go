// Package loadref evaluates Linux tunnel pressure evidence against the
// reference budgets in docs/budgets.md. It holds only pure arithmetic and
// data types; the driver in internal/loadref/cmd performs the measurements.
//
// Missing evidence is a failure in full-reference mode. A budget target is
// never changed here: each limit is a named constant copied from the table.
package loadref

import (
	"fmt"
	"slices"
	"time"
)

// Budget limits copied from docs/budgets.md. Do not relax them after a run.
const (
	FrameLimitBytes        = 16 << 10
	StreamQueueLimitBytes  = 16 << 10
	SocketQueueLimitBytes  = 128 << 10
	ConnectionsPerInstance = 500
	StreamsPerConnection   = 8
	StreamsPerInstance     = ConnectionsPerInstance * StreamsPerConnection
	AppQueueLimitBytes     = 64 << 20
	RSSLimitKiB            = 2 * 1024 * 1024
	CPULimitPercent        = 70.0
	CPUBurstLimitPercent   = 90.0
	CPUBurstWindow         = 60 * time.Second
	CPURollingWindow       = 5 * time.Minute
	UnaryP95LimitMS        = 200.0
	UnaryP99LimitMS        = 500.0
	StartupP95LimitMS      = 300.0
	StartupP99LimitMS      = 750.0
	RevocationLimitMS      = 5000.0
	WithdrawalLimitMS      = 10000.0
	DrainLimitMS           = 40000.0
	JoinLimitMS            = 10000.0
	RestartTotalLimitMS    = 60000.0
	ReferenceVCPUs         = 8
	ReferenceMinDuration   = 24 * time.Hour
)

// FrameHeaderBytes is the gRPC length prefix. The budgets bound payload, with
// the header additional, but Werks counts the header against its queue limits.
// Each configured limit therefore allows one header per stream on top of the
// budget; without it a full 16 KiB payload can never be queued.
const FrameHeaderBytes = 5

// Status is the outcome of one budget check.
type Status string

const (
	// StatusPass means the measured value met the budget.
	StatusPass Status = "pass"
	// StatusFail means the measured value overran the budget or a
	// required condition did not hold.
	StatusFail Status = "fail"
	// StatusMissing means the run did not produce the evidence.
	StatusMissing Status = "missing"
)

// Check is one row of the evaluation.
type Check struct {
	ID       string   `json:"id"`
	Area     string   `json:"area"`
	Status   Status   `json:"status"`
	Measured *float64 `json:"measured,omitempty"`
	Limit    *float64 `json:"limit,omitempty"`
	Unit     string   `json:"unit,omitempty"`
	Note     string   `json:"note,omitempty"`
}

// Latency summarizes client-observed successful samples in milliseconds.
type Latency struct {
	Count    int     `json:"count"`
	Failures uint64  `json:"failures"`
	P50MS    float64 `json:"p50_ms"`
	P95MS    float64 `json:"p95_ms"`
	P99MS    float64 `json:"p99_ms"`
	MaxMS    float64 `json:"max_ms"`
}

// FrameProbe records accept and reject behavior at the tunnel frame limit.
type FrameProbe struct {
	Instance        string `json:"instance"`
	AcceptedAtLimit bool   `json:"accepted_at_limit"`
	RejectedAbove   bool   `json:"rejected_above_limit"`
	// RejectedBy is "tunnel" when the tunnel closed the socket before any
	// upstream exchange, "upstream" when the service returned a status after
	// the tunnel forwarded the payload, or empty when nothing was rejected.
	RejectedBy string `json:"rejected_by"`
	Detail     string `json:"detail,omitempty"`
}

// CPU is one instance's processor use over the reporting window.
type CPU struct {
	Instance          string  `json:"instance"`
	WindowKind        string  `json:"window_kind"`
	WindowSeconds     float64 `json:"window_seconds"`
	AllocationVCPUs   float64 `json:"allocation_vcpus"`
	Percent           float64 `json:"percent"`
	MaxBurst60sPct    float64 `json:"max_60s_percent"`
	ProcessesObserved int     `json:"processes_observed"`
}

// Restart records one rolling restart of an instance.
type Restart struct {
	Instance             string  `json:"instance"`
	IngressWithdrawalMS  float64 `json:"ingress_withdrawal_ms"`
	ChildWithdrawalMS    float64 `json:"child_withdrawal_ms"`
	DrainMS              float64 `json:"drain_ms"`
	DrainDeadlineReached bool    `json:"drain_deadline_reached"`
	JoinMS               float64 `json:"join_ms"`
	ExitMS               float64 `json:"exit_ms"`
	TotalMS              float64 `json:"total_ms"`
	ReadyMS              float64 `json:"ready_ms"`
	ClientsActive        int     `json:"clients_active"`
	StreamsOpenAtExit    int     `json:"streams_open_at_exit"`
	ClientsAffected      int     `json:"clients_affected"`
	ClientsRecovered     int     `json:"clients_recovered"`
	RecoveryP50MS        float64 `json:"recovery_p50_ms"`
	RecoveryMaxMS        float64 `json:"recovery_max_ms"`
}

// Revocation records the grant revocation exercise.
type Revocation struct {
	CommitToLastDeliveryMS float64 `json:"commit_to_last_delivery_ms"`
	Streams                int     `json:"streams"`
	StreamsStopped         int     `json:"streams_stopped"`
	StillDeliveringAt5s    int     `json:"still_delivering_at_5s"`
}

// Goroutines compares the final goroutine count with the process baseline.
type Goroutines struct {
	Instance   string  `json:"instance"`
	Baseline   int     `json:"baseline"`
	Final      int     `json:"final"`
	SettledMS  float64 `json:"settled_ms"`
	Returned   bool    `json:"returned"`
	ProcessPID int     `json:"process_pid"`
}

// Stall records the stalled-reader exercise on each instance.
type Stall struct {
	Instance        string  `json:"instance"`
	ResetDuringStal bool    `json:"reset_during_stall"`
	FastP99MSDuring float64 `json:"fast_p99_ms_during_stall"`
	FastP99MSAfter  float64 `json:"fast_p99_ms_after_stall"`
	QueuePeakBytes  int     `json:"queue_peak_bytes"`
	QueueFinalBytes int     `json:"queue_final_bytes"`
}

// Missing names a budget row or sub-check that the run could not measure.
type Missing struct {
	ID     string `json:"id"`
	Area   string `json:"area"`
	Reason string `json:"reason"`
}

// Evidence is everything the driver measured in one run.
type Evidence struct {
	Connections     []int           `json:"connections"`
	Streams         []int           `json:"streams"`
	Frame           []FrameProbe    `json:"frame"`
	Deadlines       []DeadlineProbe `json:"deadlines"`
	Idle            []IdleProbe     `json:"idle"`
	Unary           Latency         `json:"unary"`
	Startup         Latency         `json:"startup"`
	CPU             []CPU           `json:"cpu"`
	MemoryPeakKiB   []int64         `json:"memory_peak_kib"`
	QueuePeakBytes  []int           `json:"queue_peak_bytes"`
	QueueFinalBytes []int           `json:"queue_final_bytes"`
	Restarts        []Restart       `json:"restarts"`
	Revocation      *Revocation     `json:"revocation"`
	Goroutines      []Goroutines    `json:"goroutines"`
	Stalls          []Stall         `json:"stalls"`
	UnplannedErrors uint64          `json:"unplanned_errors"`
	Missing         []Missing       `json:"missing"`
}

// Summarize sorts samples and returns nearest-rank percentiles in ms.
// It takes ownership of the slice's order and does not copy it.
func Summarize(samples []time.Duration, failures uint64) Latency {
	out := Latency{Count: len(samples), Failures: failures}
	if len(samples) == 0 {
		return out
	}
	slices.Sort(samples)
	out.P50MS = ms(Percentile(samples, .50))
	out.P95MS = ms(Percentile(samples, .95))
	out.P99MS = ms(Percentile(samples, .99))
	out.MaxMS = ms(samples[len(samples)-1])
	return out
}

// Percentile returns the nearest-rank value of a sorted slice. It returns
// zero for an empty slice and never skips the slowest sample.
func Percentile(sorted []time.Duration, p float64) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	rank := int(float64(len(sorted))*p + 0.999999999)
	if rank < 1 {
		rank = 1
	}
	if rank > len(sorted) {
		rank = len(sorted)
	}
	return sorted[rank-1]
}

func ms(d time.Duration) float64 { return float64(d) / float64(time.Millisecond) }

// Reference reports whether a run may be labelled reference evidence.
// It returns the reasons it may not.
func Reference(goos, goarch string, logicalCPUs int, duration time.Duration) (bool, []string) {
	var reasons []string
	if goos != "linux" {
		reasons = append(reasons, "os is "+goos+", not linux")
	}
	if goarch != "amd64" {
		reasons = append(reasons, "arch is "+goarch+", not amd64")
	}
	if logicalCPUs != ReferenceVCPUs {
		reasons = append(reasons, fmt.Sprintf("%d logical CPUs, not %d", logicalCPUs, ReferenceVCPUs))
	}
	if duration < ReferenceMinDuration {
		reasons = append(reasons, fmt.Sprintf("run is %s, shorter than %s", duration, ReferenceMinDuration))
	}
	return len(reasons) == 0, reasons
}

// Evaluate applies every budget row to the evidence. A check that cannot
// be measured is reported as missing rather than omitted.
func Evaluate(ev Evidence) []Check {
	var checks []Check
	add := func(c Check) { checks = append(checks, c) }

	add(scaleCheck("connections", "connections per instance", ev.Connections, ConnectionsPerInstance))
	add(scaleCheck("streams", "active streams per instance", ev.Streams, StreamsPerInstance))

	add(frameCheck(ev.Frame))
	add(deadlineCheck(ev.Deadlines))
	checks = append(checks, idleChecks(ev.Idle)...)

	add(latencyCheck("unary_p95", "unary read latency p95", ev.Unary, ev.Unary.P95MS, UnaryP95LimitMS))
	add(latencyCheck("unary_p99", "unary read latency p99", ev.Unary, ev.Unary.P99MS, UnaryP99LimitMS))
	add(latencyCheck("startup_p95", "stream startup latency p95", ev.Startup, ev.Startup.P95MS, StartupP95LimitMS))
	add(latencyCheck("startup_p99", "stream startup latency p99", ev.Startup, ev.Startup.P99MS, StartupP99LimitMS))

	add(queueCheck(ev))
	add(memoryCheck(ev.MemoryPeakKiB))
	add(cpuCheck(ev.CPU))
	add(restartCheck("ingress_withdrawal", "ingress withdrawal", ev.Restarts, func(r Restart) float64 { return r.IngressWithdrawalMS }, WithdrawalLimitMS))
	add(restartCheck("stream_drain", "stream drain", ev.Restarts, func(r Restart) float64 { return r.DrainMS }, DrainLimitMS))
	add(restartCheck("worker_join", "worker join", ev.Restarts, func(r Restart) float64 { return r.JoinMS }, JoinLimitMS))
	add(restartCheck("restart_total", "restart total", ev.Restarts, func(r Restart) float64 { return r.TotalMS }, RestartTotalLimitMS))
	add(clientRecoveryCheck(ev.Restarts))
	add(revocationCheck(ev.Revocation))
	add(goroutineCheck(ev.Goroutines))
	add(stallCheck(ev.Stalls))
	add(unplannedCheck(ev.UnplannedErrors))

	for _, m := range ev.Missing {
		add(Check{ID: m.ID, Area: m.Area, Status: StatusMissing, Note: m.Reason})
	}
	return checks
}

// Passed reports whether every check passed. Missing and failed checks
// both make the run fail. An empty list fails closed.
func Passed(checks []Check) bool {
	if len(checks) == 0 {
		return false
	}
	for _, c := range checks {
		if c.Status != StatusPass {
			return false
		}
	}
	return true
}

func f(v float64) *float64 { return &v }

func atMost(id, area string, measured, limit float64, unit, note string) Check {
	st := StatusPass
	if measured > limit {
		st = StatusFail
	}
	return Check{ID: id, Area: area, Status: st, Measured: f(measured), Limit: f(limit), Unit: unit, Note: note}
}

func scaleCheck(id, area string, counts []int, want int) Check {
	if len(counts) == 0 {
		return Check{ID: id, Area: area, Status: StatusMissing, Note: "no per-instance counts recorded"}
	}
	worst := counts[0]
	st := StatusPass
	for _, n := range counts {
		if n != want {
			st = StatusFail
		}
		if n < worst {
			worst = n
		}
	}
	return Check{ID: id, Area: area, Status: st, Measured: f(float64(worst)), Limit: f(float64(want)), Unit: "count", Note: "lowest instance shown; every instance must equal the limit"}
}

func frameCheck(probes []FrameProbe) Check {
	const id, area = "frame_boundary", "tunnel frame"
	if len(probes) == 0 {
		return Check{ID: id, Area: area, Status: StatusMissing, Note: "no boundary probe ran"}
	}
	for _, p := range probes {
		if !p.AcceptedAtLimit {
			return Check{ID: id, Area: area, Status: StatusFail, Note: p.Instance + ": payload at limit was not accepted: " + p.Detail}
		}
		if !p.RejectedAbove {
			return Check{ID: id, Area: area, Status: StatusFail, Note: p.Instance + ": payload above limit was not rejected: " + p.Detail}
		}
		if p.RejectedBy != "tunnel" {
			return Check{ID: id, Area: area, Status: StatusFail, Note: p.Instance + ": payload above limit was forwarded and rejected by " + p.RejectedBy + ", not by the tunnel: " + p.Detail}
		}
	}
	return Check{ID: id, Area: area, Status: StatusPass, Measured: f(FrameLimitBytes), Limit: f(FrameLimitBytes), Unit: "bytes", Note: "accepted at 16 KiB, rejected at 16 KiB + 1 by the tunnel"}
}

func latencyCheck(id, area string, l Latency, measured, limit float64) Check {
	if l.Count == 0 {
		return Check{ID: id, Area: area, Status: StatusMissing, Unit: "ms", Limit: f(limit), Note: "no successful samples"}
	}
	c := atMost(id, area, measured, limit, "ms", fmt.Sprintf("samples=%d failures=%d", l.Count, l.Failures))
	if l.Failures > 0 && c.Status == StatusPass {
		c.Note += "; failures are reported separately and not in percentiles"
	}
	return c
}

func queueCheck(ev Evidence) Check {
	const id, area = "queue_app", "queued data per app"
	if len(ev.QueuePeakBytes) == 0 {
		return Check{ID: id, Area: area, Status: StatusMissing, Unit: "bytes", Note: "no queue samples"}
	}
	peak := 0
	for _, p := range ev.QueuePeakBytes {
		peak = max(peak, p)
	}
	c := atMost(id, area, float64(peak), AppQueueLimitBytes, "bytes", "app-level high-water mark, worst instance")
	return c
}

func memoryCheck(peaks []int64) Check {
	const id, area = "process_rss", "process memory"
	if len(peaks) == 0 {
		return Check{ID: id, Area: area, Status: StatusMissing, Unit: "KiB", Note: "no RSS samples"}
	}
	var worst int64
	for _, p := range peaks {
		worst = max(worst, p)
	}
	return atMost(id, area, float64(worst), RSSLimitKiB, "KiB", "VmHWM peak, worst instance; the echo backend is a separate process")
}

func cpuCheck(samples []CPU) Check {
	const id, area = "cpu", "CPU percent of allocation"
	if len(samples) == 0 {
		return Check{ID: id, Area: area, Status: StatusMissing, Unit: "percent", Note: "no CPU samples"}
	}
	var worst, burst float64
	var kind string
	for _, s := range samples {
		worst = max(worst, s.Percent)
		burst = max(burst, s.MaxBurst60sPct)
		kind = s.WindowKind
	}
	c := atMost(id, area, worst, CPULimitPercent, "percent", fmt.Sprintf("%s window, worst instance; burst limit checked below", kind))
	if burst > CPUBurstLimitPercent && c.Status == StatusPass {
		c.Status = StatusFail
		c.Note += fmt.Sprintf("; 60 s burst %.1f%% exceeds %.0f%%", burst, CPUBurstLimitPercent)
	}
	return c
}

func restartCheck(id, area string, rs []Restart, pick func(Restart) float64, limit float64) Check {
	if len(rs) < 2 {
		return Check{ID: id, Area: area, Status: StatusMissing, Unit: "ms", Limit: f(limit), Note: "rolling restart of both instances did not complete"}
	}
	var worst float64
	for _, r := range rs {
		worst = max(worst, pick(r))
	}
	return atMost(id, area, worst, limit, "ms", "worst of each instance restart")
}

func clientRecoveryCheck(rs []Restart) Check {
	const id, area = "client_recovery", "client recovery after restart"
	if len(rs) < 2 {
		return Check{ID: id, Area: area, Status: StatusMissing, Note: "no restart evidence"}
	}
	st := StatusPass
	var worst float64
	note := "every client active at the signal must be disrupted and resume; no numeric target in budgets.md"
	for _, r := range rs {
		// Every active client must be disrupted at the signal and resume; a
		// client that was never disrupted is not evidence of recovery.
		if r.ClientsActive == 0 || r.ClientsAffected != r.ClientsActive || r.ClientsRecovered != r.ClientsAffected {
			st = StatusFail
			note = fmt.Sprintf("%s: active=%d affected=%d recovered=%d", r.Instance, r.ClientsActive, r.ClientsAffected, r.ClientsRecovered)
		}
		worst = max(worst, r.RecoveryMaxMS)
	}
	return Check{ID: id, Area: area, Status: st, Measured: f(worst), Unit: "ms", Note: note}
}

func revocationCheck(r *Revocation) Check {
	const id, area = "revocation", "revocation to last delivery"
	if r == nil {
		return Check{ID: id, Area: area, Status: StatusMissing, Unit: "ms", Limit: f(RevocationLimitMS), Note: "revocation exercise did not run"}
	}
	c := atMost(id, area, r.CommitToLastDeliveryMS, RevocationLimitMS, "ms", fmt.Sprintf("streams=%d stopped=%d", r.Streams, r.StreamsStopped))
	if r.StreamsStopped != r.Streams || r.StillDeliveringAt5s > 0 {
		c.Status = StatusFail
		c.Note += "; a revoked stream kept delivering"
	}
	return c
}

func goroutineCheck(gs []Goroutines) Check {
	const id, area = "goroutine_baseline", "goroutine baseline return"
	if len(gs) == 0 {
		return Check{ID: id, Area: area, Status: StatusMissing, Note: "no goroutine samples"}
	}
	st := StatusPass
	var worstSettle float64
	for _, g := range gs {
		if !g.Returned {
			st = StatusFail
		}
		worstSettle = max(worstSettle, g.SettledMS)
	}
	return Check{ID: id, Area: area, Status: st, Measured: f(worstSettle), Unit: "ms", Note: "time to return to baseline or the settle limit, worst instance"}
}

func stallCheck(ss []Stall) Check {
	const id, area = "stalled_reader_credits", "stalled reader credits"
	if len(ss) == 0 {
		return Check{ID: id, Area: area, Status: StatusMissing, Note: "stalled reader did not run"}
	}
	st := StatusPass
	note := ""
	for _, s := range ss {
		if !s.ResetDuringStal {
			st = StatusFail
			note += s.Instance + ": stalled reader was not reset; "
		}
		if s.QueueFinalBytes != 0 {
			st = StatusFail
			note += fmt.Sprintf("%s: queue %d bytes after drain; ", s.Instance, s.QueueFinalBytes)
		}
	}
	if note == "" {
		note = "stalled reader reset, queue returned to zero"
	}
	return Check{ID: id, Area: area, Status: st, Note: note}
}

func unplannedCheck(n uint64) Check {
	const id, area = "unplanned_errors", "errors outside planned disruption"
	st := StatusPass
	if n != 0 {
		st = StatusFail
	}
	return Check{ID: id, Area: area, Status: st, Measured: f(float64(n)), Limit: f(0), Unit: "count"}
}

// CPUPoint is one process CPU counter sample.
type CPUPoint struct {
	At    time.Duration
	PID   int
	Ticks uint64
}

// CPUFromPoints computes the rolling CPU percentage over the trailing window
// (or the whole series when shorter) and the worst 60-second window. ticksPerSecond
// is USER_HZ, which is 100 on Linux. Samples from one PID form segments;
// a PID change starts a new segment and does not count as CPU time.
func CPUFromPoints(points []CPUPoint, ticksPerSecond float64, allocVCPUs float64) (CPU, error) {
	if ticksPerSecond <= 0 || allocVCPUs <= 0 {
		return CPU{}, fmt.Errorf("loadref: invalid CPU scale")
	}
	type seg struct {
		end  time.Duration
		dt   time.Duration
		tick float64
	}
	var segs []seg
	pids := map[int]bool{}
	for i := 1; i < len(points); i++ {
		prev, cur := points[i-1], points[i]
		pids[cur.PID] = true
		if prev.PID != cur.PID || cur.At <= prev.At || cur.Ticks < prev.Ticks {
			continue
		}
		segs = append(segs, seg{end: cur.At, dt: cur.At - prev.At, tick: float64(cur.Ticks - prev.Ticks)})
	}
	if len(segs) == 0 {
		return CPU{}, fmt.Errorf("loadref: no CPU segments")
	}
	total := points[len(points)-1].At - points[0].At
	window := min(CPURollingWindow, total)
	kind := "whole-run"
	if window == CPURollingWindow {
		kind = "rolling-5m"
	}
	end := points[len(points)-1].At
	var wdt time.Duration
	var wtick float64
	for _, s := range segs {
		if s.end > end-window {
			wdt += s.dt
			wtick += s.tick
		}
	}
	if wdt <= 0 {
		return CPU{}, fmt.Errorf("loadref: empty CPU window")
	}
	percent := wtick / ticksPerSecond / wdt.Seconds() / allocVCPUs * 100

	// Worst sliding window of CPUBurstWindow over the segments.
	var burst float64
	for i := range segs {
		var dt time.Duration
		var tick float64
		start := segs[i].end - CPUBurstWindow
		for j := i; j >= 0 && segs[j].end > start; j-- {
			dt += segs[j].dt
			tick += segs[j].tick
		}
		if dt >= CPUBurstWindow/2 {
			burst = max(burst, tick/ticksPerSecond/dt.Seconds()/allocVCPUs*100)
		}
	}
	return CPU{WindowKind: kind, WindowSeconds: wdt.Seconds(), AllocationVCPUs: allocVCPUs, Percent: percent, MaxBurst60sPct: burst, ProcessesObserved: len(pids)}, nil
}
