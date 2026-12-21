//go:build !js || !wasm

package main

import (
	"testing"
	"time"
)

func TestPercentileUsesSortedSamples(t *testing.T) {
	values := []time.Duration{5 * time.Millisecond, time.Millisecond, 3 * time.Millisecond, 2 * time.Millisecond, 4 * time.Millisecond}
	sortDurations(values)
	for _, tc := range []struct {
		name string
		p    float64
		want time.Duration
	}{{"p50", .50, 3 * time.Millisecond}, {"p95", .95, 4 * time.Millisecond}, {"p99", .99, 4 * time.Millisecond}} {
		t.Run(tc.name, func(t *testing.T) {
			if got := percentile(values, tc.p); got != tc.want {
				t.Fatalf("percentile(%g) = %s, want %s", tc.p, got, tc.want)
			}
		})
	}
}

func TestBudgetAggregatesInspectEverySample(t *testing.T) {
	results := []instanceResult{{Samples: []sample{{RSSKiB: 10, QueuePeakBytes: 32}, {RSSKiB: 2 * 1024 * 1024, QueuePeakBytes: 64 << 20}}}, {Samples: []sample{{RSSKiB: 10, QueuePeakBytes: 32}}}}
	if !allRSSBelow(results, 2*1024*1024) {
		t.Fatal("RSS exactly at cap should pass")
	}
	if !allQueueBelow(results, 64<<20) {
		t.Fatal("queue exactly at cap should pass")
	}
	results[0].Samples[1].RSSKiB++
	if allRSSBelow(results, 2*1024*1024) {
		t.Fatal("RSS above cap passed")
	}
	results[0].Samples[1].QueuePeakBytes++
	if allQueueBelow(results, 64<<20) {
		t.Fatal("queue above cap passed")
	}
}

func TestMissingResourceSamplesFailClosed(t *testing.T) {
	if allRSSBelow(nil, 2*1024*1024) || allQueueBelow(nil, 64<<20) || allQueuesEmpty(nil) || hasSamples(nil) {
		t.Fatal("missing process samples passed a budget check")
	}
}
