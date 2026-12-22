package h3

import (
	"testing"
	"time"
)

func TestQUICConfigKeepsZeroRTTOff(t *testing.T) {
	for _, opts := range [][]Option{nil, {WithIdleTimeout(time.Minute)}} {
		if cfg := New(opts...).quicConfig(); cfg.Allow0RTT {
			t.Fatal("Allow0RTT = true, want false")
		}
	}
	if got := New(WithIdleTimeout(time.Minute)).quicConfig().MaxIdleTimeout; got != time.Minute {
		t.Fatalf("MaxIdleTimeout = %v, want 1m", got)
	}
	if got := New(WithIdleTimeout(-time.Second)).quicConfig().MaxIdleTimeout; got != 0 {
		t.Fatalf("negative idle timeout = %v, want quic default 0", got)
	}
}
