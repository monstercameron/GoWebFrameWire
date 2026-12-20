// Package operator exposes application status to authorized operators.
package operator

import (
	"time"

	"github.com/monstercameron/GoWebFrameWerks/rpc"
	"github.com/monstercameron/GoWebFrameWire/render"
)

// Stream declares the typed status stream on a fresh Werks registry. Use it
// with SubscribeWith on the client and mount the matching exact path on the
// private operator mux. The monitor owns its own isolated server binding.
func Stream(reg *rpc.Registry) *rpc.StreamDef[struct{}, Snapshot] {
	return rpc.Stream[struct{}, Snapshot](reg, "operator.status")
}

// ActivityOutcome is a fixed result class for a delegated operation.
type ActivityOutcome string

const (
	// ActivitySuccess means the delegated operation completed successfully.
	ActivitySuccess ActivityOutcome = "success"
	// ActivityDenied means the delegated operation was denied.
	ActivityDenied ActivityOutcome = "denied"
	// ActivityFailed means the delegated operation failed.
	ActivityFailed ActivityOutcome = "failed"
	// ActivityCancelled means the delegated operation was cancelled.
	ActivityCancelled ActivityOutcome = "cancelled"
)

// ActivityEntry is a bounded summary of one delegated operation.
type ActivityEntry struct {
	Tenant     string          `json:"tenant"`
	Subject    string          `json:"subject"`
	ClientID   string          `json:"client_id"`
	Operation  string          `json:"operation"`
	Outcome    ActivityOutcome `json:"outcome"`
	RequestID  string          `json:"request_id"`
	RecordedAt time.Time       `json:"recorded_at"`
}

// Calls summarizes RPC counters without exposing method names.
type Calls struct {
	Requests int64 `json:"requests"`
	Errors   int64 `json:"errors"`
	InFlight int64 `json:"in_flight"`
}

// Snapshot is the common JSON and SSE view for one authorized application.
// ActiveHTTPRequests includes the monitor request itself. Subscribers counts
// only live operator subscriptions on this monitor.
type Snapshot struct {
	ApplicationID      string           `json:"application_id"`
	Ready              bool             `json:"ready"`
	Degraded           bool             `json:"degraded"`
	ObservedAt         time.Time        `json:"observed_at,omitzero"`
	ActiveHTTPRequests int              `json:"active_http_requests"`
	ActiveSSE          int64            `json:"active_sse"`
	Checks             int              `json:"checks"`
	UnhealthyChecks    int              `json:"unhealthy_checks"`
	DroppedLogs        uint64           `json:"dropped_logs"`
	Draining           bool             `json:"draining"`
	Subscribers        int64            `json:"subscribers"`
	RPC                *Calls           `json:"rpc,omitempty"`
	Render             *render.Pressure `json:"render,omitempty"`
	Activity           []ActivityEntry  `json:"activity,omitempty"`
}
