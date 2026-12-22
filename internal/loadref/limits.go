package loadref

import "fmt"

// Tunnel time limits copied from docs/budgets.md.
const (
	CallDeadlineLimitMS = 2000.0
	StreamIdleLimitMS   = 60000.0
	SocketIdleLimitMS   = 120000.0
)

// DeadlineProbe records a call to a method that never answers.
type DeadlineProbe struct {
	Instance string  `json:"instance"`
	EndedMS  float64 `json:"ended_ms"`
	// DeadlineExceeded is the status the caller must see.
	DeadlineExceeded bool   `json:"deadline_exceeded"`
	Detail           string `json:"detail,omitempty"`
}

// IdleProbe records how long the tunnel kept a quiet stream and an unused
// socket, and whether it kept a stream that stayed in use.
type IdleProbe struct {
	Instance       string  `json:"instance"`
	StreamClosedMS float64 `json:"stream_closed_ms"`
	SocketClosedMS float64 `json:"socket_closed_ms"`
	// StreamClosed and SocketClosed are false when the probe gave up waiting.
	StreamClosed bool `json:"stream_closed"`
	SocketClosed bool `json:"socket_closed"`
	// ActiveKept means a stream with regular traffic outlived the stream limit.
	ActiveKept bool   `json:"active_kept"`
	Detail     string `json:"detail,omitempty"`
}

func deadlineCheck(probes []DeadlineProbe) Check {
	const id, area = "rpc_deadline", "RPC deadline"
	if len(probes) == 0 {
		return Check{ID: id, Area: area, Status: StatusMissing, Unit: "ms", Limit: f(CallDeadlineLimitMS), Note: "no blocked call ran"}
	}
	worst, note, ok := 0.0, "blocked call, worst instance", true
	for _, p := range probes {
		worst = max(worst, p.EndedMS)
		if !p.DeadlineExceeded {
			ok, note = false, p.Instance+": blocked call did not end with DeadlineExceeded: "+p.Detail
		}
	}
	c := atMost(id, area, worst, CallDeadlineLimitMS, "ms", note)
	if !ok {
		c.Status = StatusFail
	}
	return c
}

func idleChecks(probes []IdleProbe) []Check {
	const streamArea, socketArea = "per-stream idle timeout", "per-socket idle timeout"
	if len(probes) == 0 {
		return []Check{
			{ID: "stream_idle", Area: streamArea, Status: StatusMissing, Unit: "ms", Limit: f(StreamIdleLimitMS), Note: "no quiet stream was observed for the full limit"},
			{ID: "socket_idle", Area: socketArea, Status: StatusMissing, Unit: "ms", Limit: f(SocketIdleLimitMS), Note: "no unused socket was observed for the full limit"},
		}
	}
	idle := func(id, area string, limit float64, at func(IdleProbe) (float64, bool)) Check {
		worst, note, ok := 0.0, "worst instance", true
		for _, p := range probes {
			took, closed := at(p)
			worst = max(worst, took)
			switch {
			case !closed:
				ok, note = false, p.Instance+": still open: "+p.Detail
			case took < limit/2:
				ok, note = false, fmt.Sprintf("%s: closed after %.0f ms, too early to be the idle limit: %s", p.Instance, took, p.Detail)
			}
		}
		c := atMost(id, area, worst, limit, "ms", note)
		if !ok {
			c.Status = StatusFail
		}
		return c
	}
	stream := idle("stream_idle", streamArea, StreamIdleLimitMS, func(p IdleProbe) (float64, bool) { return p.StreamClosedMS, p.StreamClosed })
	for _, p := range probes {
		if !p.ActiveKept {
			stream.Status = StatusFail
			stream.Note = p.Instance + ": a stream in use was closed: " + p.Detail
		}
	}
	return []Check{stream, idle("socket_idle", socketArea, SocketIdleLimitMS, func(p IdleProbe) (float64, bool) { return p.SocketClosedMS, p.SocketClosed })}
}
