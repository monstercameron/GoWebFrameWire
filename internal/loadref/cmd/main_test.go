//go:build !js || !wasm

package main

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/monstercameron/GoWebFrameWire/internal/loadref"
)

func TestHistogramBucketsAreUpperInclusive(t *testing.T) {
	samples := []time.Duration{time.Millisecond, 1500 * time.Microsecond, 3 * time.Second}
	got := histogram(samples)
	counts := map[string]int{}
	for _, b := range got {
		counts[b.LeMS] = b.Count
	}
	if counts["1"] != 1 || counts["2"] != 1 || counts["+Inf"] != 1 {
		t.Fatalf("histogram = %+v", got)
	}
}

func TestReadProcParsesOwnProcess(t *testing.T) {
	ps, err := readProc(os.Getpid())
	if err != nil {
		t.Fatal(err)
	}
	if ps.RSSKiB <= 0 || ps.HWMKiB < ps.RSSKiB {
		t.Fatalf("readProc(self) = %+v, want positive RSS and HWM >= RSS", ps)
	}
}

func TestReadProcRejectsMissingProcess(t *testing.T) {
	if _, err := readProc(1 << 30); err == nil {
		t.Fatal("readProc accepted a nonexistent pid")
	}
}

func TestAggregateRestartsCountsOnlyWindowedClients(t *testing.T) {
	sig := time.Now()
	ready := sig.Add(10 * time.Second)
	inst := &instance{name: "instance-a"}
	rec := &restartRec{ev: loadref.Restart{Instance: "instance-a"}, sig: sig, ready: ready}
	recovered := &slot{kind: kindFast, inst: inst, events: []recoveryEvent{{failedAt: sig.Add(time.Second), recoveredAt: sig.Add(3 * time.Second)}}}
	pending := &slot{kind: kindFast, inst: inst, pending: sig.Add(2 * time.Second)}
	outside := &slot{kind: kindFast, inst: inst, events: []recoveryEvent{{failedAt: sig.Add(-time.Minute), recoveredAt: sig.Add(-time.Second)}}}
	revocable := &slot{kind: kindRevocable, inst: inst, pending: sig.Add(time.Second)}
	other := &slot{kind: kindFast, inst: &instance{name: "instance-b"}, pending: sig.Add(time.Second)}
	out := aggregateRestarts([]*restartRec{rec}, []*slot{recovered, pending, outside, revocable, other})
	if len(out) != 1 {
		t.Fatalf("got %d restarts", len(out))
	}
	got := out[0]
	if got.ClientsAffected != 2 || got.ClientsRecovered != 1 {
		t.Fatalf("affected=%d recovered=%d, want 2 and 1 (%+v)", got.ClientsAffected, got.ClientsRecovered, got)
	}
	if got.RecoveryMaxMS != 2000 {
		t.Fatalf("recovery max = %.0f ms, want 2000", got.RecoveryMaxMS)
	}
}

func TestSlotFailureClassification(t *testing.T) {
	rs := &runState{ctx: context.Background(), col: &collector{}}
	in := &instance{name: "instance-a"}
	fast := &slot{kind: kindFast, inst: in, rs: rs}
	fast.markFailure(nil)
	if rs.col.unplanned.Load() != 1 {
		t.Fatalf("unplanned = %d, want 1 for a steady-state fast failure", rs.col.unplanned.Load())
	}
	in.restarting.Store(true)
	fast.markFailure(nil)
	stall := &slot{kind: kindStall, inst: in, rs: rs}
	stall.markFailure(nil)
	in.restarting.Store(false)
	if rs.col.unplanned.Load() != 1 {
		t.Fatalf("unplanned = %d after planned failures, want 1", rs.col.unplanned.Load())
	}
}
