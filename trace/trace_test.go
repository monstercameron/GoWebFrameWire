//go:build !js || !wasm

package trace

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/monstercameron/GoWebFrameWerks/rpc"
)

const validTraceparent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"

func TestBoundary(t *testing.T) {
	parent, _ := rpc.ParseTraceparent(validTraceparent)
	for _, tc := range []struct {
		name  string
		h     http.Header
		valid bool
	}{
		{"valid", http.Header{"Traceparent": {validTraceparent}}, true},
		{"missing", nil, false},
		{"empty alias", http.Header{"Traceparent": {validTraceparent}, "traceparent": nil}, false},
		{"duplicate", http.Header{"Traceparent": {validTraceparent, validTraceparent}}, false},
		{"combined", http.Header{"Traceparent": {validTraceparent + "," + validTraceparent}}, false},
		{"upper case", http.Header{"Traceparent": {strings.ToUpper(validTraceparent)}}, false},
		{"unsupported", http.Header{"Traceparent": {"01" + validTraceparent[2:]}}, false},
		{"zero trace", http.Header{"Traceparent": {"00-00000000000000000000000000000000-00f067aa0ba902b7-01"}}, false},
		{"zero span", http.Header{"Traceparent": {"00-4bf92f3577b34da6a3ce929d0e0e4736-0000000000000000-01"}}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest("GET", "/", nil)
			req.Header = tc.h
			if tc.h != nil {
				req.Header["baggage"] = []string{"user=secret"}
				req.Header["Tracestate"] = []string{"vendor=secret"}
			}
			Wrap(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
				got, ok := rpc.TraceFromContext(r.Context())
				if !ok || (got.TraceID == parent.TraceID) != tc.valid || got.SpanID == parent.SpanID || got.Sampled || got.TraceState != "" {
					t.Fatalf("server trace = %+v, want valid child or fresh local trace", got)
				}
				if len(r.Header) != 1 || r.Header.Get("Traceparent") != rpc.FormatTraceparent(got) {
					t.Errorf("headers = %v, want sanitized trace only", r.Header)
				}
			}), false).ServeHTTP(httptest.NewRecorder(), req)
			if tc.h != nil && req.Header.Get("Tracestate") == "" {
				t.Error("incoming headers mutated")
			}
		})
	}
}

func TestBoundaryStripsCanaryBaggageAndVendorState(t *testing.T) {
	const token = "SYN_BEARER_002"
	req := httptest.NewRequest(http.MethodGet, "/?email=SYN_EMAIL_005", nil)
	req.Header.Set("Traceparent", validTraceparent)
	req.Header.Set("Baggage", "token="+token)
	req.Header.Set("Tracestate", "vendor=SYN_PRIVATE_004")
	var serialized string
	Wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		trace, ok := rpc.TraceFromContext(r.Context())
		if !ok {
			t.Fatal("trace missing from context")
		}
		serialized = r.Header.Get("Baggage") + r.Header.Get("Tracestate") + rpc.FormatTraceparent(trace)
		w.WriteHeader(http.StatusNoContent)
	}), false).ServeHTTP(httptest.NewRecorder(), req)
	for _, canary := range []string{token, "SYN_PRIVATE_004"} {
		if strings.Contains(serialized, canary) {
			t.Errorf("trace output exposed %q: %s", canary, serialized)
		}
	}
}

func TestInjectHTTP(t *testing.T) {
	parent := rpc.NewTraceContext()
	parent.TraceState = "user=secret"
	base := rpc.WithTraceContext(context.Background(), parent)
	seen := map[string]bool{parent.SpanID: true}
	for range 2 {
		h := http.Header{"baggage": {"user=secret"}, "Tracestate": {"vendor=secret"}, "traceparent": {"stale"}, "Traceparent": {"old"}, "Accept": {"text/plain"}}
		ctx, err := InjectHTTP(base, h)
		if err != nil {
			t.Fatal(err)
		}
		child, ok := rpc.TraceFromContext(ctx)
		if !ok || child.TraceID != parent.TraceID || seen[child.SpanID] || !child.Sampled || child.TraceState != "" {
			t.Fatalf("child = %+v, want independent child", child)
		}
		seen[child.SpanID] = true
		if len(h) != 2 || h.Get("Accept") != "text/plain" || h.Get("Traceparent") != rpc.FormatTraceparent(child) {
			t.Fatalf("headers = %v, want one traceparent and original Accept", h)
		}
	}
	if _, err := InjectHTTP(base, nil); err == nil {
		t.Fatal("nil header accepted")
	}
	h := make(http.Header)
	fresh, err := InjectHTTP(context.Background(), h)
	got, ok := rpc.TraceFromContext(fresh)
	if err != nil || !ok || got.Sampled {
		t.Fatalf("fresh trace = %+v, %v, want unsampled", got, err)
	}
}

func FuzzExtract(f *testing.F) {
	f.Add(validTraceparent)
	f.Add("")
	f.Add("01" + validTraceparent[2:])
	f.Fuzz(func(t *testing.T, s string) {
		tc, ok := extract(http.Header{"traceparent": {s}})
		if ok && (!tc.Valid() || len(s) != 55 || !strings.HasPrefix(s, "00-")) {
			t.Fatalf("accepted %q", s)
		}
	})
}
