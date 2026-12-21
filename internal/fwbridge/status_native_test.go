//go:build !js || !wasm

package fwbridge

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/monstercameron/GoWebFrameWire/operator"
	"github.com/monstercameron/GoWebFrameWire/render"
)

func FuzzDecodeSnapshot(f *testing.F) {
	f.Add([]byte(`{"application_id":"feed","ready":true,"degraded":false,"active_http_requests":0,"active_sse":0,"checks":[],"unhealthy_checks":0,"dropped_logs":0,"draining":false,"subscribers":0}`), "feed")
	f.Add([]byte(`{"application_id":null}`), "feed")
	f.Add([]byte{0xff, '{', '}'}, "feed")
	f.Fuzz(func(t *testing.T, body []byte, app string) {
		if len(body) > maxStatusBodyBytes+1 || len(app) > 1024 {
			t.Skip()
		}
		_, _ = decodeSnapshot(body, app)
	})
}

func FuzzValidStatusURL(f *testing.F) {
	for _, seed := range []string{"https://status.example.test/status", "http://status.example.test", "https://user@status.example.test", "https://status.example.test/?token=x", ""} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, raw string) {
		if len(raw) > 4096 {
			t.Skip()
		}
		_ = validStatusURL(raw)
	})
}

func TestStatusGetsScopedSnapshotOverTrustedHTTPS(t *testing.T) {
	const body = `{"application_id":"feed-a","ready":true,"degraded":false,"active_http_requests":2,"active_sse":1,"checks":3,"unhealthy_checks":0,"dropped_logs":3,"draining":false,"subscribers":1,"rpc":{"requests":8,"errors":1,"in_flight":2}}`
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/status" {
			t.Errorf("request = %s %s, want GET /status", r.Method, r.URL.RequestURI())
		}
		if got := r.Header.Get("Authorization"); got != "Bearer caller-secret" {
			t.Errorf("Authorization = %q, want caller bearer", got)
		}
		if got := r.Header.Get("Accept"); got != "application/json" {
			t.Errorf("Accept = %q, want application/json", got)
		}
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		_, _ = w.Write([]byte(body))
	}))
	defer server.Close()

	got, err := Status(context.Background(), StatusConfig{
		URL: server.URL + "/status", BearerToken: "caller-secret", ApplicationID: "feed-a", Timeout: time.Second, Client: server.Client(),
	})
	if err != nil {
		t.Fatal(err)
	}
	if got.ApplicationID != "feed-a" || !got.Ready || got.RPC == nil || got.RPC.Requests != 8 {
		t.Fatalf("snapshot = %+v, want scoped decoded view", got)
	}
}

func TestDecodeCurrentOperatorSnapshot(t *testing.T) {
	want := operator.Snapshot{
		ApplicationID: "feed-a", Ready: true, ActiveSSE: 2, Checks: 1,
		RPC: &operator.Calls{Requests: 12}, Render: &render.Pressure{TotalWait: 7 * time.Millisecond},
	}
	body, err := json.Marshal(want)
	if err != nil {
		t.Fatal(err)
	}
	got, err := decodeSnapshot(body, "feed-a")
	if err != nil || got.ActiveSSE != 2 || got.Render == nil || got.Render.TotalWait != 7*time.Millisecond {
		t.Fatalf("got %+v, %v, want active streams and nanosecond render totals", got, err)
	}
	if _, err := decodeSnapshot(body, "feed-b"); !errors.Is(err, ErrStatusResponse) {
		t.Fatalf("wrong app got %v, want rejected snapshot", err)
	}
	for _, tc := range []struct{ from, to string }{
		{`"checks":1`, `"checks":1,"checks":1`},
		{`"checks":1`, `"Checks":1`},
		{`"checks":1`, `"checks":null`},
		{`"unhealthy_checks":0`, `"unhealthy_checks":2`},
		{`"active_sse":2`, `"active_sse":-1`},
		{`"requests":12`, `"requests":null`},
		{`"requests":12,`, ""},
		{`"total_wait":7000000`, `"total_wait":null`},
		{`"ready":true`, `"ready":true,"token":"private"`},
	} {
		bad := strings.Replace(string(body), tc.from, tc.to, 1)
		if bad == string(body) {
			t.Fatalf("missing field in fixture: %s", tc.from)
		}
		if _, err := decodeSnapshot([]byte(bad), "feed-a"); !errors.Is(err, ErrStatusResponse) {
			t.Errorf("replacement %q got %v, want rejected snapshot", tc.to, err)
		}
	}
}

func TestStatusRejectsInvalidConfigurationWithoutRequest(t *testing.T) {
	server := httptest.NewTLSServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		t.Error("invalid configuration reached endpoint")
	}))
	defer server.Close()
	base := StatusConfig{URL: server.URL, BearerToken: "token", ApplicationID: "feed-a", Timeout: time.Second, Client: server.Client()}
	for _, tc := range []struct {
		name string
		edit func(*StatusConfig)
	}{
		{"http URL", func(c *StatusConfig) { c.URL = "http://example.test/status" }},
		{"userinfo", func(c *StatusConfig) { c.URL = strings.Replace(c.URL, "https://", "https://user:pass@", 1) }},
		{"query", func(c *StatusConfig) { c.URL += "?app=feed-b" }},
		{"fragment", func(c *StatusConfig) { c.URL += "#status" }},
		{"empty bearer", func(c *StatusConfig) { c.BearerToken = "" }},
		{"malformed bearer", func(c *StatusConfig) { c.BearerToken = "two words" }},
		{"empty app", func(c *StatusConfig) { c.ApplicationID = "" }},
		{"invalid timeout", func(c *StatusConfig) { c.Timeout = 0 }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := base
			tc.edit(&cfg)
			if _, err := Status(context.Background(), cfg); !errors.Is(err, ErrStatusConfig) {
				t.Fatalf("Status error = %v, want ErrStatusConfig", err)
			}
		})
	}
}

func TestStatusBindsApplicationAndRejectsMalformedResponses(t *testing.T) {
	for _, tc := range []struct {
		name        string
		status      int
		contentType string
		body        string
		wantErr     error
	}{
		{name: "wrong application", status: http.StatusOK, contentType: "application/json", body: `{"application_id":"feed-b"}`, wantErr: ErrStatusResponse},
		{name: "null scalar", status: http.StatusOK, contentType: "application/json", body: `{"application_id":"feed-a","ready":null,"degraded":false,"active_http_requests":0,"dropped_logs":0,"draining":false,"subscribers":0}`, wantErr: ErrStatusResponse},
		{name: "negative scalar", status: http.StatusOK, contentType: "application/json", body: `{"application_id":"feed-a","active_http_requests":-1}`, wantErr: ErrStatusResponse},
		{name: "invalid nested scalar", status: http.StatusOK, contentType: "application/json", body: `{"application_id":"feed-a","rpc":{"requests":-1}}`, wantErr: ErrStatusResponse},
		{name: "malformed json", status: http.StatusOK, contentType: "application/json", body: `{`, wantErr: ErrStatusResponse},
		{name: "trailing json", status: http.StatusOK, contentType: "application/json", body: `{"application_id":"feed-a"}{}`, wantErr: ErrStatusResponse},
		{name: "wrong content type", status: http.StatusOK, contentType: "text/plain", body: `{"application_id":"feed-a"}`, wantErr: ErrStatusResponse},
		{name: "provider response", status: http.StatusInternalServerError, contentType: "text/plain", body: "secret-provider-error", wantErr: ErrStatusRequest},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", tc.contentType)
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte(tc.body))
			}))
			defer server.Close()
			cfg := statusTestConfig(server)
			_, err := Status(context.Background(), cfg)
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("Status error = %v, want %v", err, tc.wantErr)
			}
			if err != nil && (strings.Contains(err.Error(), "secret-provider-error") || strings.Contains(err.Error(), cfg.BearerToken) || strings.Contains(err.Error(), server.URL)) {
				t.Fatalf("error leaked private details: %v", err)
			}
		})
	}
}

func TestStatusBoundsBodyAndDoesNotFollowRedirects(t *testing.T) {
	for _, tc := range []struct {
		name    string
		handler http.HandlerFunc
		want    error
	}{
		{
			name: "oversized response", want: ErrStatusResponse,
			handler: func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				_, _ = fmt.Fprintf(w, `{"application_id":"feed-a","padding":"%s"}`, strings.Repeat("x", maxStatusBodyBytes))
			},
		},
		{
			name: "redirect", want: ErrStatusRequest,
			handler: func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Location", "https://redirect.example.test/steal")
				w.WriteHeader(http.StatusFound)
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewTLSServer(tc.handler)
			defer server.Close()
			cfg := statusTestConfig(server)
			_, err := Status(context.Background(), cfg)
			if !errors.Is(err, tc.want) {
				t.Fatalf("Status error = %v, want %v", err, tc.want)
			}
		})
	}
}

func TestStatusSanitizesTransportErrors(t *testing.T) {
	server := httptest.NewTLSServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	server.Close()
	cfg := StatusConfig{URL: server.URL, BearerToken: "caller-secret", ApplicationID: "feed-a", Timeout: time.Second, Client: server.Client()}
	_, err := Status(context.Background(), cfg)
	if !errors.Is(err, ErrStatusRequest) || strings.Contains(err.Error(), "caller-secret") || strings.Contains(err.Error(), server.URL) {
		t.Fatalf("Status error = %v, want sanitized ErrStatusRequest", err)
	}
}

func statusTestConfig(server *httptest.Server) StatusConfig {
	return StatusConfig{URL: server.URL + "/status", BearerToken: "caller-secret", ApplicationID: "feed-a", Timeout: time.Second, Client: server.Client()}
}
