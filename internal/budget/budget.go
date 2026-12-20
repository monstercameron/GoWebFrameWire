// Package budget checks arithmetic relationships in the proposed reference
// deployment budgets. It does not configure or measure a running server.
package budget

import (
	"fmt"
	"math"
)

const maxRevocationSeconds = 5

// Reference contains the proposed reference limits in their documented units.
type Reference struct {
	RevocationSeconds     int
	LeaseSeconds          int
	StreamQueueKiB        int
	StreamsPerSocket      int
	SocketQueueKiB        int
	Connections           int
	AppQueueMiB           int
	ProcessMemoryMiB      int
	RetryHours            int
	ReplayRetentionHours  int
	IngressWithdrawalSecs int
	StreamDrainSecs       int
	WorkerJoinSecs        int
	ShutdownBudgetSecs    int
}

// Validate rejects reference settings whose declared safety budgets conflict.
func (r Reference) Validate() error {
	if r.RevocationSeconds <= 0 || r.RevocationSeconds > maxRevocationSeconds {
		return fmt.Errorf("revocation window must be between 1 and %d seconds", maxRevocationSeconds)
	}
	if r.LeaseSeconds <= 0 || r.LeaseSeconds > r.RevocationSeconds {
		return fmt.Errorf("lease must be positive and no longer than the revocation window")
	}
	if r.StreamQueueKiB <= 0 || r.StreamsPerSocket <= 0 || r.SocketQueueKiB <= 0 {
		return fmt.Errorf("stream and socket queue budgets must be positive")
	}
	if r.StreamQueueKiB > r.SocketQueueKiB/r.StreamsPerSocket {
		return fmt.Errorf("stream queues exceed the socket queue budget")
	}
	if r.Connections <= 0 || r.AppQueueMiB <= 0 || r.ProcessMemoryMiB <= 0 {
		return fmt.Errorf("connection and memory budgets must be positive")
	}
	if r.AppQueueMiB > math.MaxInt/1024 {
		return fmt.Errorf("app queue budget cannot be represented in KiB")
	}
	if r.Connections > r.AppQueueMiB*1024/r.SocketQueueKiB {
		return fmt.Errorf("socket queues exceed the app queue budget")
	}
	if r.AppQueueMiB > r.ProcessMemoryMiB {
		return fmt.Errorf("app queue budget exceeds the process memory budget")
	}
	if r.RetryHours <= 0 || r.ReplayRetentionHours < r.RetryHours {
		return fmt.Errorf("replay retention must cover the positive retry window")
	}
	if r.IngressWithdrawalSecs < 0 || r.StreamDrainSecs < 0 || r.WorkerJoinSecs < 0 || r.ShutdownBudgetSecs <= 0 {
		return fmt.Errorf("shutdown phases must be nonnegative within a positive total budget")
	}
	remaining := r.ShutdownBudgetSecs - r.IngressWithdrawalSecs
	if r.StreamDrainSecs > remaining || r.WorkerJoinSecs > remaining-r.StreamDrainSecs {
		return fmt.Errorf("shutdown phases exceed the total shutdown budget")
	}
	return nil
}
