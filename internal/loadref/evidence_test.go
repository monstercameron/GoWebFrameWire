package loadref

import (
	"strings"
	"testing"
	"time"
)

func passingEvidence() Evidence {
	return Evidence{
		Connections:     []int{500, 500},
		Streams:         []int{4000, 4000},
		Frame:           []FrameProbe{{Instance: "a", AcceptedAtLimit: true, RejectedAbove: true, RejectedBy: "tunnel"}, {Instance: "b", AcceptedAtLimit: true, RejectedAbove: true, RejectedBy: "tunnel"}},
		Deadlines:       []DeadlineProbe{{Instance: "a", EndedMS: 1905, DeadlineExceeded: true}, {Instance: "b", EndedMS: 1910, DeadlineExceeded: true}},
		Idle:            []IdleProbe{{Instance: "a", StreamClosed: true, StreamClosedMS: 55010, SocketClosed: true, SocketClosedMS: 115010, ActiveKept: true}},
		Unary:           Latency{Count: 10, P50MS: 3, P95MS: 20, P99MS: 40},
		Startup:         Latency{Count: 10, P50MS: 5, P95MS: 30, P99MS: 60},
		CPU:             []CPU{{Instance: "a", WindowKind: "whole-run", Percent: 40, MaxBurst60sPct: 50}, {Instance: "b", WindowKind: "whole-run", Percent: 41, MaxBurst60sPct: 52}},
		MemoryPeakKiB:   []int64{300 * 1024, 310 * 1024},
		QueuePeakBytes:  []int{1 << 20, 2 << 20},
		QueueFinalBytes: []int{0, 0},
		Restarts: []Restart{
			{Instance: "a", IngressWithdrawalMS: 5, DrainMS: 38000, JoinMS: 100, TotalMS: 39000, ClientsActive: 4000, ClientsAffected: 4000, ClientsRecovered: 4000, RecoveryMaxMS: 2000},
			{Instance: "b", IngressWithdrawalMS: 5, DrainMS: 38000, JoinMS: 100, TotalMS: 39000, ClientsActive: 4000, ClientsAffected: 4000, ClientsRecovered: 4000, RecoveryMaxMS: 2000},
		},
		Revocation: &Revocation{CommitToLastDeliveryMS: 12, Streams: 8, StreamsStopped: 8},
		Goroutines: []Goroutines{{Instance: "a", Baseline: 50, Final: 50, Returned: true, SettledMS: 1000}, {Instance: "b", Baseline: 50, Final: 50, Returned: true, SettledMS: 1000}},
		Stalls:     []Stall{{Instance: "a", ResetDuringStal: true, QueueFinalBytes: 0}, {Instance: "b", ResetDuringStal: true, QueueFinalBytes: 0}},
	}
}

func statusOf(checks []Check, id string) (Check, bool) {
	for _, c := range checks {
		if c.ID == id {
			return c, true
		}
	}
	return Check{}, false
}

func TestEvaluateFullyMeasuredRunPasses(t *testing.T) {
	ev := passingEvidence()
	ev.Missing = nil
	checks := Evaluate(ev)
	if !Passed(checks) {
		for _, c := range checks {
			if c.Status != StatusPass {
				t.Logf("not passing: %+v", c)
			}
		}
		t.Fatal("fully measured passing evidence did not pass")
	}
}

func TestEvaluateMissingEvidenceFailsClosed(t *testing.T) {
	ev := passingEvidence()
	ev.Missing = []Missing{{ID: "postgres_recovery", Area: "recovery", Reason: "no authority"}}
	checks := Evaluate(ev)
	if Passed(checks) {
		t.Fatal("run with a missing check passed")
	}
	c, ok := statusOf(checks, "postgres_recovery")
	if !ok || c.Status != StatusMissing {
		t.Fatalf("postgres_recovery = %+v, want missing", c)
	}
}

func TestEvaluateEmptyEvidenceFails(t *testing.T) {
	if Passed(Evaluate(Evidence{})) {
		t.Fatal("empty evidence passed")
	}
}

func TestBudgetBoundariesAreInclusive(t *testing.T) {
	tests := []struct {
		name string
		edit func(*Evidence)
		id   string
		want Status
	}{
		{"unary p95 at limit", func(e *Evidence) { e.Unary.P95MS = UnaryP95LimitMS }, "unary_p95", StatusPass},
		{"unary p95 over limit", func(e *Evidence) { e.Unary.P95MS = UnaryP95LimitMS + 0.001 }, "unary_p95", StatusFail},
		{"unary p99 over limit", func(e *Evidence) { e.Unary.P99MS = 501 }, "unary_p99", StatusFail},
		{"startup p95 over limit", func(e *Evidence) { e.Startup.P95MS = 301 }, "startup_p95", StatusFail},
		{"startup p99 at limit", func(e *Evidence) { e.Startup.P99MS = StartupP99LimitMS }, "startup_p99", StatusPass},
		{"cpu over 70", func(e *Evidence) { e.CPU[1].Percent = 70.5 }, "cpu", StatusFail},
		{"cpu burst over 90", func(e *Evidence) { e.CPU[0].MaxBurst60sPct = 91 }, "cpu", StatusFail},
		{"rss over 2 GiB", func(e *Evidence) { e.MemoryPeakKiB[0] = RSSLimitKiB + 1 }, "process_rss", StatusFail},
		{"rss at 2 GiB", func(e *Evidence) { e.MemoryPeakKiB[0] = RSSLimitKiB }, "process_rss", StatusPass},
		{"queue over 64 MiB", func(e *Evidence) { e.QueuePeakBytes[1] = AppQueueLimitBytes + 1 }, "queue_app", StatusFail},
		{"queue at 64 MiB", func(e *Evidence) { e.QueuePeakBytes[1] = AppQueueLimitBytes }, "queue_app", StatusPass},
		{"revocation 5 s exact", func(e *Evidence) { e.Revocation.CommitToLastDeliveryMS = RevocationLimitMS }, "revocation", StatusPass},
		{"revocation over 5 s", func(e *Evidence) { e.Revocation.CommitToLastDeliveryMS = 5001 }, "revocation", StatusFail},
		{"revoked stream still alive", func(e *Evidence) { e.Revocation.StreamsStopped = 7 }, "revocation", StatusFail},
		{"drain over 40 s", func(e *Evidence) { e.Restarts[0].DrainMS = DrainLimitMS + 1 }, "stream_drain", StatusFail},
		{"join over 10 s", func(e *Evidence) { e.Restarts[1].JoinMS = JoinLimitMS + 1 }, "worker_join", StatusFail},
		{"withdrawal over 10 s", func(e *Evidence) { e.Restarts[1].IngressWithdrawalMS = WithdrawalLimitMS + 1 }, "ingress_withdrawal", StatusFail},
		{"restart total over 60 s", func(e *Evidence) { e.Restarts[0].TotalMS = RestartTotalLimitMS + 1 }, "restart_total", StatusFail},
		{"client not recovered", func(e *Evidence) { e.Restarts[0].ClientsRecovered = 3999 }, "client_recovery", StatusFail},
		{"active client never disrupted", func(e *Evidence) { e.Restarts[1].ClientsAffected = 2700; e.Restarts[1].ClientsRecovered = 2700 }, "client_recovery", StatusFail},
		{"restart with no active clients", func(e *Evidence) { e.Restarts[0].ClientsActive = 0 }, "client_recovery", StatusFail},
		{"goroutines did not return", func(e *Evidence) { e.Goroutines[0].Returned = false }, "goroutine_baseline", StatusFail},
		{"queue credits not returned", func(e *Evidence) { e.Stalls[0].QueueFinalBytes = 16 }, "stalled_reader_credits", StatusFail},
		{"stalled reader not reset", func(e *Evidence) { e.Stalls[1].ResetDuringStal = false }, "stalled_reader_credits", StatusFail},
		{"unplanned error", func(e *Evidence) { e.UnplannedErrors = 1 }, "unplanned_errors", StatusFail},
		{"connections short", func(e *Evidence) { e.Connections[0] = 499 }, "connections", StatusFail},
		{"streams short", func(e *Evidence) { e.Streams[1] = 3999 }, "streams", StatusFail},
		{"frame at limit rejected", func(e *Evidence) { e.Frame[0].AcceptedAtLimit = false }, "frame_boundary", StatusFail},
		{"frame above limit forwarded", func(e *Evidence) { e.Frame[1].RejectedBy = "upstream" }, "frame_boundary", StatusFail},
		{"frame above limit accepted", func(e *Evidence) { e.Frame[1].RejectedAbove = false }, "frame_boundary", StatusFail},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ev := passingEvidence()
			ev.Missing = nil
			tc.edit(&ev)
			c, ok := statusOf(Evaluate(ev), tc.id)
			if !ok {
				t.Fatalf("check %q not produced", tc.id)
			}
			if c.Status != tc.want {
				t.Fatalf("status = %s, want %s (%+v)", c.Status, tc.want, c)
			}
		})
	}
}

func TestFrameBoundaryNamesUpstreamRejection(t *testing.T) {
	ev := passingEvidence()
	ev.Frame[0].RejectedBy = "upstream"
	ev.Frame[0].Detail = "status 8"
	c, _ := statusOf(Evaluate(ev), "frame_boundary")
	if c.Status != StatusFail || !strings.Contains(c.Note, "upstream") {
		t.Fatalf("frame check = %+v, want fail naming upstream", c)
	}
}

func TestReferenceRequiresLinuxAmd64EightVCPUsAndDay(t *testing.T) {
	day := ReferenceMinDuration
	tests := []struct {
		name   string
		goos   string
		arch   string
		cpus   int
		dur    time.Duration
		wantOK bool
	}{
		{"reference", "linux", "amd64", 8, day, true},
		{"longer than day", "linux", "amd64", 8, 25 * time.Hour, true},
		{"arm64 host", "linux", "arm64", 8, day, false},
		{"darwin", "darwin", "amd64", 8, day, false},
		{"18 cpus", "linux", "amd64", 18, day, false},
		{"three minutes", "linux", "amd64", 8, 3 * time.Minute, false},
		{"just under day", "linux", "amd64", 8, day - time.Second, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ok, reasons := Reference(tc.goos, tc.arch, tc.cpus, tc.dur)
			if ok != tc.wantOK {
				t.Fatalf("Reference() = %v (%v), want %v", ok, reasons, tc.wantOK)
			}
			if !ok && len(reasons) == 0 {
				t.Fatal("non-reference run gave no reason")
			}
		})
	}
}

func TestPercentileNearestRankIncludesSlowestSample(t *testing.T) {
	sorted := []time.Duration{1, 2, 3, 4, 5}
	for _, tc := range []struct {
		p    float64
		want time.Duration
	}{{0, 1}, {.5, 3}, {.95, 5}, {.99, 5}, {1, 5}} {
		if got := Percentile(sorted, tc.p); got != tc.want {
			t.Errorf("Percentile(%g) = %d, want %d", tc.p, got, tc.want)
		}
	}
	if got := Percentile(nil, .99); got != 0 {
		t.Fatalf("Percentile(empty) = %d, want 0", got)
	}
}

func TestSummarizeReportsFailuresSeparately(t *testing.T) {
	samples := []time.Duration{3 * time.Millisecond, time.Millisecond, 2 * time.Millisecond}
	got := Summarize(samples, 4)
	if got.Count != 3 || got.Failures != 4 || got.MaxMS != 3 || got.P50MS != 2 {
		t.Fatalf("Summarize = %+v", got)
	}
}

func TestCPURollingWindowAndBurst(t *testing.T) {
	// One process at a constant 4 cores of CPU time (400 ticks per second at USER_HZ=100)
	// over 120 seconds, measured every second, on an 8-vCPU allocation: 50%.
	var pts []CPUPoint
	for s := 0; s <= 120; s++ {
		pts = append(pts, CPUPoint{At: time.Duration(s) * time.Second, PID: 7, Ticks: uint64(s * 400)})
	}
	got, err := CPUFromPoints(pts, 100, 8)
	if err != nil {
		t.Fatal(err)
	}
	if got.WindowKind != "whole-run" || got.WindowSeconds != 120 {
		t.Fatalf("window = %s %.0f s, want whole-run 120 s", got.WindowKind, got.WindowSeconds)
	}
	if abs(got.Percent-50) > 0.01 || abs(got.MaxBurst60sPct-50) > 0.01 {
		t.Fatalf("percent=%.3f burst=%.3f, want 50", got.Percent, got.MaxBurst60sPct)
	}
}

func TestCPURollingWindowIsFiveMinutesWhenLonger(t *testing.T) {
	// First 4 minutes idle, last 6 minutes at 8 cores (100% of 8 vCPU).
	var pts []CPUPoint
	var ticks uint64
	for s := 0; s <= 600; s++ {
		if s > 240 {
			ticks += 800
		}
		pts = append(pts, CPUPoint{At: time.Duration(s) * time.Second, PID: 1, Ticks: ticks})
	}
	got, err := CPUFromPoints(pts, 100, 8)
	if err != nil {
		t.Fatal(err)
	}
	if got.WindowKind != "rolling-5m" || got.WindowSeconds != 300 {
		t.Fatalf("window = %s %.0f s, want rolling-5m 300 s", got.WindowKind, got.WindowSeconds)
	}
	if abs(got.Percent-100) > 0.01 || got.MaxBurst60sPct < 99.9 {
		t.Fatalf("percent=%.3f burst=%.3f, want 100", got.Percent, got.MaxBurst60sPct)
	}
}

func TestCPUIgnoresPIDChangeAcrossRestart(t *testing.T) {
	pts := []CPUPoint{
		{At: 0, PID: 1, Ticks: 1000},
		{At: time.Second, PID: 1, Ticks: 1400},
		{At: 2 * time.Second, PID: 2, Ticks: 10},
		{At: 3 * time.Second, PID: 2, Ticks: 410},
	}
	got, err := CPUFromPoints(pts, 100, 8)
	if err != nil {
		t.Fatal(err)
	}
	// Two 1-second segments carry 800 ticks (8 CPU-seconds) over 2 s on 8 vCPUs.
	if abs(got.Percent-(800.0/100/2/8*100)) > 0.01 {
		t.Fatalf("percent=%.3f, want the two segments only", got.Percent)
	}
}

func TestCPUFromPointsRejectsBadInput(t *testing.T) {
	if _, err := CPUFromPoints(nil, 100, 8); err == nil {
		t.Fatal("empty series accepted")
	}
	if _, err := CPUFromPoints([]CPUPoint{{}, {At: time.Second}}, 0, 8); err == nil {
		t.Fatal("zero USER_HZ accepted")
	}
}

func abs(x float64) float64 {
	if x < 0 {
		return -x
	}
	return x
}
