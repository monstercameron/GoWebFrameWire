package budget

import (
	"math"
	"testing"
)

func TestReferenceValidate(t *testing.T) {
	base := Reference{
		RevocationSeconds:     5,
		LeaseSeconds:          5,
		StreamQueueKiB:        16,
		StreamsPerSocket:      8,
		SocketQueueKiB:        128,
		Connections:           500,
		AppQueueMiB:           64,
		ProcessMemoryMiB:      2048,
		RetryHours:            24,
		ReplayRetentionHours:  168,
		IngressWithdrawalSecs: 10,
		StreamDrainSecs:       40,
		WorkerJoinSecs:        10,
		ShutdownBudgetSecs:    60,
	}
	cases := []struct {
		name string
		edit func(*Reference)
		want bool
	}{
		{name: "reference budgets fit", want: true},
		{name: "zero stream queue", edit: func(r *Reference) { r.StreamQueueKiB = 0 }},
		{name: "zero connections", edit: func(r *Reference) { r.Connections = 0 }},
		{name: "overflowing stream counts", edit: func(r *Reference) { r.StreamsPerSocket = math.MaxInt }},
		{name: "overflowing connection counts", edit: func(r *Reference) { r.Connections = math.MaxInt }},
		{name: "unrepresentable queue size", edit: func(r *Reference) { r.AppQueueMiB, r.ProcessMemoryMiB = math.MaxInt, math.MaxInt }},
		{name: "overflowing drain time", edit: func(r *Reference) { r.StreamDrainSecs = math.MaxInt }},
		{name: "revocation exceeds five seconds", edit: func(r *Reference) { r.RevocationSeconds = 6 }},
		{name: "lease exceeds revocation", edit: func(r *Reference) { r.LeaseSeconds = 6 }},
		{name: "stream queues exceed socket", edit: func(r *Reference) { r.StreamsPerSocket = 9 }},
		{name: "sockets exceed app queue", edit: func(r *Reference) { r.Connections = 513 }},
		{name: "app queue exceeds process memory", edit: func(r *Reference) { r.AppQueueMiB = 2049 }},
		{name: "retry exceeds replay retention", edit: func(r *Reference) { r.RetryHours = 169 }},
		{name: "shutdown phases exceed total budget", edit: func(r *Reference) { r.IngressWithdrawalSecs = 11 }},
		{name: "propagation exceeds shutdown budget", edit: func(r *Reference) { r.IngressWithdrawalSecs = 61 }},
		{name: "negative shutdown phase", edit: func(r *Reference) { r.WorkerJoinSecs = -1 }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := base
			if tc.edit != nil {
				tc.edit(&r)
			}
			err := r.Validate()
			got := err == nil
			if got != tc.want {
				t.Fatalf("Validate() success = %v, want %v (err %v)", got, tc.want, err)
			}
		})
	}
}
