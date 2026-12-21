//go:build !js || !wasm

package wire_test

import (
	"context"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/monstercameron/GoWebFrameWerks/rpc"
	wire "github.com/monstercameron/GoWebFrameWire/wire"
)

func TestRPCMetricsSettleAfterPanic(t *testing.T) {
	contract := rpc.NewRegistry()
	query := rpc.Query[int, int](contract, "feed.read")
	m := rpc.NewMetricsRegistry()
	if _, err := wire.New(wire.WithRPCMetrics(m)); err == nil {
		t.Fatal("metrics accepted without a contract")
	}
	s, err := wire.New(wire.WithRegistry(contract), wire.WithRPCMetrics(m), wire.WithPublicProcedure(query, func(_ context.Context, n int) (int, error) {
		if n < 0 {
			panic("SYN_DETAIL")
		}
		return n, nil
	}))
	if err != nil {
		t.Fatal(err)
	}
	h := s.Wrap(s.Binding().HTTPHandler())
	for _, tc := range []struct {
		in     string
		status int
	}{{"1", 200}, {"-1", 500}} {
		r := httptest.NewRequest("POST", "/_fw/rpc/feed.read", strings.NewReader(tc.in))
		r.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != tc.status || strings.Contains(w.Body.String(), "SYN_DETAIL") {
			t.Fatalf("response %d %q, want safe status %d", w.Code, w.Body.String(), tc.status)
		}
	}
	got := m.Snapshot()
	if len(got) != 1 || got[0].Procedure != query.Name() || got[0].Errors != 1 || got[0].Requests != 2 || got[0].InFlight != 0 {
		t.Fatalf("snapshots=%+v, want two completed calls and one error", got)
	}
}
