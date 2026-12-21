//go:build !js || !wasm

package boundary

import (
	"crypto/tls"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"runtime"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/monstercameron/GoWebFrameWerks/app"
)

func TestNewResolvesProxyAndChecksHostBeforeBody(t *testing.T) {
	mw, err := New(Config{
		TrustedProxyCIDRs: []string{"10.0.0.0/8"},
		Hosts:             []string{"feed.example.test", "[2001:db8::1]"},
		PublicOrigins:     []string{"https://feed.example.test", "https://[2001:db8::1]"},
	})
	if err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name, remote, forwarded, forwardedHost, host string
		status                                       int
		client                                       string
	}{
		{name: "trusted proxy", remote: "10.0.0.2:443", forwarded: "203.0.113.9", host: "feed.example.test", status: 204, client: "203.0.113.9"},
		{name: "trusted external host", remote: "10.0.0.3:443", forwardedHost: "feed.example.test", host: "internal.local:8080", status: 204, client: "10.0.0.3"},
		{name: "untrusted forwarding ignored", remote: "192.0.2.7:443", forwarded: "203.0.113.9", host: "feed.example.test", status: 204, client: "192.0.2.7"},
		{name: "unknown host denied before body", remote: "192.0.2.7:443", host: "evil.example.test", status: 403},
		{name: "IPv6 host", remote: "192.0.2.7:443", host: "[2001:db8::1]", status: 204, client: "192.0.2.7"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			body := &countingReader{}
			r := httptest.NewRequest(http.MethodPost, "https://"+tc.host+"/", body)
			r.Host, r.RemoteAddr = tc.host, tc.remote
			if tc.forwarded != "" {
				r.Header.Set("X-Forwarded-For", tc.forwarded)
			}
			if tc.forwardedHost != "" {
				r.Header.Set("X-Forwarded-Host", tc.forwardedHost)
			}
			r.Header.Set("X-Forwarded-Proto", "https")
			if tc.remote == "192.0.2.7:443" {
				r.TLS = &tls.ConnectionState{}
			}
			var peerClient string
			h := mw(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				resolved, ok := app.PeerFrom(r.Context())
				if !ok {
					t.Fatal("Werks peer missing")
				}
				peerClient = resolved.Client.String()
				w.WriteHeader(http.StatusNoContent)
			}))
			w := httptest.NewRecorder()
			h.ServeHTTP(w, r)
			if w.Code != tc.status {
				t.Fatalf("got status %d, want %d", w.Code, tc.status)
			}
			if tc.client != "" && peerClient != tc.client {
				t.Fatalf("got client %q, want %q", peerClient, tc.client)
			}
			if tc.status != 204 && body.read {
				t.Fatal("denial read request body")
			}
		})
	}
}

func TestNewRejectsOriginAndMalformedTrustedChainBeforeBody(t *testing.T) {
	mw, err := New(Config{TrustedProxyCIDRs: []string{"10.0.0.0/8"}, Hosts: []string{"feed.example.test"}, PublicOrigins: []string{"https://feed.example.test"}})
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ name, remote, origin, forwarded string }{
		{name: "untrusted origin", remote: "192.0.2.8:443", origin: "https://evil.example.test"},
		{name: "malformed trusted chain", remote: "10.0.0.1:443", forwarded: "203.0.113.4,not-an-address"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body := &countingReader{}
			r := httptest.NewRequest(http.MethodPost, "https://feed.example.test/", body)
			r.Host, r.RemoteAddr, r.TLS = "feed.example.test", tc.remote, &tls.ConnectionState{}
			if tc.origin != "" {
				r.Header.Set("Origin", tc.origin)
			}
			if tc.forwarded != "" {
				r.Header.Set("X-Forwarded-For", tc.forwarded)
			}
			w := httptest.NewRecorder()
			mw(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { t.Fatal("denied request reached handler") })).ServeHTTP(w, r)
			if w.Code < 400 {
				t.Fatalf("got status %d, want denial", w.Code)
			}
			if body.read {
				t.Fatal("denial read request body")
			}
		})
	}
}

func FuzzCanonicalOrigin(f *testing.F) {
	for _, seed := range []string{"https://example.test", "http://127.0.0.1:80", "https://user@example.test", "https://example.test/path", "file:///tmp/x", "https://[::1]:443"} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, raw string) {
		if len(raw) > 4096 {
			t.Skip()
		}
		got, err := canonicalOrigin(raw)
		if err != nil {
			return
		}
		again, err := canonicalOrigin(got)
		if err != nil || again != got {
			t.Fatalf("canonical origin %q changed to %q, %v", got, again, err)
		}
	})
}

func TestNewCredentialedPreflightHasVaryAndExplicitPolicy(t *testing.T) {
	mw, err := New(Config{
		Hosts: []string{"feed.example.test"}, PublicOrigins: []string{"https://feed.example.test"},
		CORS: &CORSConfig{Origins: []string{"https://console.example.test"}, Methods: []string{"POST"}, Headers: []string{"Content-Type", "X-Request-ID"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	r := httptest.NewRequest(http.MethodOptions, "https://feed.example.test/api", nil)
	r.Host = "feed.example.test"
	r.Header.Set("Origin", "https://console.example.test")
	r.Header.Set("Access-Control-Request-Method", "POST")
	r.Header.Set("Access-Control-Request-Headers", "content-type, x-request-id")
	w := httptest.NewRecorder()
	mw(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { t.Fatal("preflight reached handler") })).ServeHTTP(w, r)
	if w.Code != http.StatusNoContent {
		t.Fatalf("got status %d, want 204", w.Code)
	}
	vary := strings.Join(w.Header().Values("Vary"), ",")
	for _, want := range []string{"Origin", "Access-Control-Request-Method", "Access-Control-Request-Headers"} {
		if !strings.Contains(strings.ToLower(vary), strings.ToLower(want)) {
			t.Fatalf("Vary %q missing %q", vary, want)
		}
	}
	if got := w.Header().Get("Access-Control-Allow-Origin"); got != "https://console.example.test" {
		t.Fatalf("got allow-origin %q", got)
	}
	if w.Header().Get("Access-Control-Allow-Credentials") != "true" {
		t.Fatal("credentialed CORS header missing")
	}
}

func TestCookieProtectionFailsClosedWithoutEvidence(t *testing.T) {
	called := false
	h := CookieProtection(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { called = true }))
	body := &countingReader{}
	r := httptest.NewRequest(http.MethodPost, "https://feed.example.test/write", body)
	r.Header.Set("Cookie", "session=test")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if called || w.Code != http.StatusForbidden || body.read {
		t.Fatalf("handler called=%v status=%d body_read=%v, want denial before handler or body read", called, w.Code, body.read)
	}
}

func TestCookieProtectionUsesVerifiedProxyHost(t *testing.T) {
	mw, err := New(Config{TrustedProxyCIDRs: []string{"10.0.0.0/8"}, Hosts: []string{"feed.example.test"}, PublicOrigins: []string{"https://feed.example.test"}})
	if err != nil {
		t.Fatal(err)
	}
	called := false
	r := httptest.NewRequest(http.MethodPost, "https://internal.local/write", nil)
	r.Host, r.RemoteAddr = "internal.local", "10.0.0.4:443"
	r.Header.Set("X-Forwarded-Host", "feed.example.test")
	r.Header.Set("X-Forwarded-Proto", "https")
	r.Header.Set("Origin", "https://feed.example.test")
	w := httptest.NewRecorder()
	mw(CookieProtection(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { called = true }))).ServeHTTP(w, r)
	if !called || w.Code != http.StatusOK {
		t.Fatalf("handler called=%v status=%d", called, w.Code)
	}
}

func BenchmarkNewDirectHTTPBoundary(b *testing.B) {
	mw, err := New(Config{
		Hosts:         []string{"feed.example.test"},
		PublicOrigins: []string{"https://feed.example.test"},
	})
	if err != nil {
		b.Fatal(err)
	}
	h := mw(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		r := httptest.NewRequest(http.MethodGet, "https://feed.example.test/health", nil)
		r.RemoteAddr = "192.0.2.7:443"
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != http.StatusNoContent {
			b.Fatalf("got status %d, want %d", w.Code, http.StatusNoContent)
		}
	}
}

func TestBoundaryHTTPSoak(t *testing.T) {
	rawDuration := os.Getenv("WIRE_BOUNDARY_SOAK")
	if rawDuration == "" {
		t.Skip("set WIRE_BOUNDARY_SOAK to run the local HTTP soak")
	}
	duration, err := time.ParseDuration(rawDuration)
	if err != nil || duration <= 0 || duration > 30*time.Minute {
		t.Fatalf("WIRE_BOUNDARY_SOAK = %q, want duration from 0 through 30m", rawDuration)
	}
	mw, err := New(Config{
		Hosts: []string{"feed.example.test"}, PublicOrigins: []string{"https://feed.example.test"},
	})
	if err != nil {
		t.Fatal(err)
	}
	h := mw(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	const sampleEvery = 1024
	latencies := make([]int64, 0, 16_384)
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	started := time.Now()
	deadline := started.Add(duration)
	var completed, failures uint64
	for time.Now().Before(deadline) {
		requestStart := time.Now()
		r := httptest.NewRequest(http.MethodGet, "https://feed.example.test/health", nil)
		r.RemoteAddr = "192.0.2.7:443"
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		elapsed := time.Since(requestStart)
		completed++
		if w.Code != http.StatusNoContent {
			failures++
		}
		if completed%sampleEvery == 0 {
			latencies = append(latencies, elapsed.Nanoseconds())
		}
	}
	ended := time.Now()
	runtime.ReadMemStats(&after)
	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
	percentile := func(p int) int64 {
		if len(latencies) == 0 {
			return 0
		}
		index := (p*len(latencies)+99)/100 - 1
		return latencies[index]
	}
	elapsed := ended.Sub(started)
	t.Logf("local boundary soak start=%s end=%s duration=%s completed=%d failures=%d requests_per_second=%.2f sampled=%d p95_ns=%d p99_ns=%d total_alloc_bytes=%d gc_cycles=%d", started.UTC().Format(time.RFC3339), ended.UTC().Format(time.RFC3339), elapsed, completed, failures, float64(completed)/elapsed.Seconds(), len(latencies), percentile(95), percentile(99), after.TotalAlloc-before.TotalAlloc, after.NumGC-before.NumGC)
	if failures != 0 {
		t.Fatalf("boundary soak had %d non-204 responses", failures)
	}
}

type countingReader struct{ read bool }

func (r *countingReader) Read([]byte) (int, error) { r.read = true; return 0, io.EOF }
