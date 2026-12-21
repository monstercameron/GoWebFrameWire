//go:build !js || !wasm

package wire_test

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/monstercameron/GoWebFrameWerks/app"
	"github.com/monstercameron/GoWebFrameWerks/rpc"
	"github.com/monstercameron/GoWebFrameWire/boundary"
	"github.com/monstercameron/GoWebFrameWire/identity"
	wire "github.com/monstercameron/GoWebFrameWire/wire"
)

type peerQuota struct {
	keys []string
}

type countedReader struct {
	reader *strings.Reader
	reads  int
}

func (r *countedReader) Read(p []byte) (int, error) {
	r.reads++
	return r.reader.Read(p)
}

func (q *peerQuota) Allow(_ context.Context, key string) (bool, time.Duration, error) {
	q.keys = append(q.keys, key)
	return true, 0, nil
}

func TestBoundarySharesTrustedPeerWithHTTPRPCQuotaAndLogs(t *testing.T) {
	registry := rpc.NewRegistry()
	query := rpc.Query[int, int](registry, "feed.read")
	op, err := identity.NewOperation(query.Name())
	if err != nil {
		t.Fatal(err)
	}
	quota := new(peerQuota)
	var logs bytes.Buffer
	var handlerPeers []app.Peer
	var handlerPrincipals []identity.Principal
	var rawHeaders []http.Header
	server, err := wire.New(
		wire.WithRegistry(registry),
		wire.WithLogger(slog.New(slog.NewJSONHandler(&logs, nil))),
		wire.WithAuthenticator("web-app", &authResult{principal: authPrincipal(), outcome: identity.Allow()}),
		wire.WithProcedure(query, func(ctx context.Context, n int) (int, error) {
			peer, ok := app.PeerFrom(ctx)
			if !ok {
				return 0, errors.New("resolved peer missing in RPC handler")
			}
			handlerPeers = append(handlerPeers, peer)
			principal, ok := identity.From(ctx)
			if !ok {
				return 0, errors.New("verified identity missing in RPC handler")
			}
			handlerPrincipals = append(handlerPrincipals, principal)
			return n + 1, nil
		}, func(context.Context, identity.Principal) identity.Outcome { return identity.Allow() }),
		wire.WithLimits(op, wire.WithQuota(wire.PerClient, quota)),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := server.Shutdown(context.Background()); err != nil {
			t.Errorf("shutdown: %v", err)
		}
	})

	route, err := server.Protect(op, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		peer, ok := app.PeerFrom(r.Context())
		if !ok {
			t.Error("protected HTTP route lost resolved peer")
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		rawHeaders = append(rawHeaders, r.Header.Clone())
		got, err := rpc.Invoke[int, int](r.Context(), server.Binding(), query, 41)
		if err != nil || got != 42 {
			t.Errorf("RPC invoke got %d, %v, want 42, nil", got, err)
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		w.Header().Set("X-Test-HTTP-Client", peer.Client.String())
		w.Header().Set("X-Test-HTTP-Origin", peer.Scheme+"://"+peer.Host)
		w.WriteHeader(http.StatusNoContent)
	}))
	if err != nil {
		t.Fatal(err)
	}
	outer, err := boundary.New(boundary.Config{
		TrustedProxyCIDRs: []string{"10.0.0.0/8"},
		Hosts:             []string{"feed.example.test"},
		PublicOrigins:     []string{"https://feed.example.test"},
	})
	if err != nil {
		t.Fatal(err)
	}
	handler := outer(server.Wrap(route))

	trusted := httptest.NewRequest(http.MethodGet, "http://internal", nil)
	trusted.Host = "service.internal"
	trusted.RemoteAddr = "10.0.0.2:443"
	trusted.Header.Set("X-Forwarded-For", "203.0.113.9, 10.0.0.1")
	trusted.Header.Set("X-Forwarded-Host", "feed.example.test")
	trusted.Header.Set("X-Forwarded-Proto", "https")
	trusted.Header.Set("Origin", "https://feed.example.test")
	trusted.Header.Set("Authorization", "Bearer trusted-test")
	trusted.Header.Set("X-Forwarded-User", "forged-user")
	trusted.Header.Set("X-Tenant-ID", "forged-tenant")
	trustedResponse := httptest.NewRecorder()
	handler.ServeHTTP(trustedResponse, trusted)
	if trustedResponse.Code != http.StatusNoContent {
		t.Fatalf("trusted response = %d %q, want 204", trustedResponse.Code, trustedResponse.Body.String())
	}
	if got := trustedResponse.Header().Get("X-Test-HTTP-Client"); got != "203.0.113.9" {
		t.Errorf("HTTP client = %q, want resolved forwarded client", got)
	}
	if got := trustedResponse.Header().Get("X-Test-HTTP-Origin"); got != "https://feed.example.test" {
		t.Errorf("HTTP external origin = %q, want https://feed.example.test", got)
	}

	untrusted := httptest.NewRequest(http.MethodGet, "http://feed.example.test/", nil)
	untrusted.RemoteAddr = "198.51.100.8:54321"
	untrusted.Header.Set("X-Forwarded-For", "192.0.2.77")
	untrusted.Header.Set("X-Forwarded-Host", "evil.example.test")
	untrusted.Header.Set("X-Forwarded-Proto", "http")
	untrusted.TLS = &tls.ConnectionState{}
	untrusted.Header.Set("Origin", "http://feed.example.test")
	untrusted.Header.Set("Authorization", "Bearer untrusted-test")
	untrustedResponse := httptest.NewRecorder()
	handler.ServeHTTP(untrustedResponse, untrusted)
	if untrustedResponse.Code != http.StatusForbidden {
		t.Errorf("untrusted forged-origin response = %d, want 403", untrustedResponse.Code)
	}
	// Untrusted forwarding fields cannot override the direct TLS peer.
	untrusted.Header.Set("Origin", "https://feed.example.test")
	untrustedResponse = httptest.NewRecorder()
	handler.ServeHTTP(untrustedResponse, untrusted)
	if untrustedResponse.Code != http.StatusNoContent {
		t.Errorf("untrusted direct-peer response = %d, want 204", untrustedResponse.Code)
	}
	if got := untrustedResponse.Header().Get("X-Test-HTTP-Client"); got != "198.51.100.8" {
		t.Errorf("untrusted HTTP client = %q, want socket peer", got)
	}

	if got, want := quota.keys, []string{
		"7:web-app|9:feed.read|1:1|11:203.0.113.9|",
		"7:web-app|9:feed.read|1:1|12:198.51.100.8|",
	}; !slices.Equal(got, want) {
		t.Errorf("quota keys = %q, want %q", got, want)
	}
	if len(handlerPeers) != 2 || handlerPeers[0].Client.String() != "203.0.113.9" || handlerPeers[0].Host != "feed.example.test" || handlerPeers[0].Scheme != "https" || handlerPeers[1].Client.String() != "198.51.100.8" || handlerPeers[1].Host != "feed.example.test" {
		t.Errorf("RPC handler peers = %+v, want trusted external and untrusted socket peer", handlerPeers)
	}
	if len(handlerPrincipals) != 2 {
		t.Errorf("RPC handler principals = %+v, want two authenticated principals", handlerPrincipals)
	} else {
		for i, principal := range handlerPrincipals {
			if principal.Subject != "user-1" || principal.Tenant != "tenant-1" || principal.Issuer != "issuer-1" {
				t.Errorf("RPC principal %d = %+v, want authenticator result; forwarded identity headers must not be authoritative", i, principal)
			}
		}
	}
	if len(rawHeaders) != 2 {
		t.Fatalf("received %d header sets, want two", len(rawHeaders))
	}
	for _, header := range rawHeaders {
		for _, name := range []string{"X-Forwarded-User", "X-Tenant-ID", "X-Forwarded-For", "X-Forwarded-Host", "X-Forwarded-Proto"} {
			if header.Get(name) != "" {
				t.Errorf("handler received unverified %s", name)
			}
		}
	}
	if trusted.Header.Get("X-Forwarded-User") != "forged-user" {
		t.Error("boundary mutated the original request")
	}
	if err := server.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
	logText := logs.String()
	if strings.Count(logText, `"msg":"http request complete"`) != 2 {
		t.Errorf("completion logs = %q, want one per dispatched request", logText)
	}
	for _, source := range []string{"trusted_proxy", "ignored_forwarding"} {
		if strings.Count(logText, `"peer_source":"`+source+`"`) != 1 {
			t.Errorf("missing %s trust decision", source)
		}
	}
	if strings.Count(logText, `"external_origin":"https://feed.example.test"`) != 2 || strings.Contains(logText, "client_ip") {
		t.Error("default records must include only the validated origin and trust decision")
	}
	for _, secret := range []string{"trusted-test", "untrusted-test", "forged-user", "forged-tenant", "192.0.2.77", "203.0.113.9", "198.51.100.8"} {
		if strings.Contains(logText, secret) {
			t.Errorf("access log exposed request identity/header value %q: %s", secret, logText)
		}
	}
}

func TestBoundaryRejectsMalformedTrustedForwardingAndUnsafeOrigins(t *testing.T) {
	server, err := wire.New()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := server.Shutdown(context.Background()); err != nil {
			t.Errorf("shutdown: %v", err)
		}
	})
	outer, err := boundary.New(boundary.Config{
		TrustedProxyCIDRs: []string{"10.0.0.0/8"},
		Hosts:             []string{"feed.example.test"},
		PublicOrigins:     []string{"https://feed.example.test"},
	})
	if err != nil {
		t.Fatal(err)
	}
	called := false
	handler := outer(server.Wrap(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { called = true })))
	for _, tc := range []struct {
		name   string
		set    func(http.Header)
		origin string
		status int
	}{
		{name: "malformed chain", set: func(h http.Header) { h.Set("X-Forwarded-For", "203.0.113.4, invalid") }, origin: "https://feed.example.test", status: http.StatusBadRequest},
		{name: "duplicate chain", set: func(h http.Header) { h.Add("X-Forwarded-For", "203.0.113.4"); h.Add("X-Forwarded-For", "203.0.113.5") }, origin: "https://feed.example.test", status: http.StatusBadRequest},
		{name: "unsupported Forwarded", set: func(h http.Header) { h.Set("Forwarded", "for=203.0.113.4;proto=https;host=feed.example.test") }, origin: "https://feed.example.test", status: http.StatusBadRequest},
		{name: "duplicate origin", set: func(h http.Header) { h.Add("Origin", "https://evil.example.test") }, origin: "https://feed.example.test", status: http.StatusForbidden},
		{name: "disallowed origin", set: func(http.Header) {}, origin: "https://evil.example.test", status: http.StatusForbidden},
	} {
		t.Run(tc.name, func(t *testing.T) {
			called = false
			body := &countedReader{reader: strings.NewReader("unread-body")}
			r := httptest.NewRequest(http.MethodPost, "http://internal", body)
			r.Host = "service.internal"
			r.RemoteAddr = "10.0.0.2:443"
			r.Header.Set("X-Forwarded-Host", "feed.example.test")
			r.Header.Set("X-Forwarded-Proto", "https")
			r.Header.Set("Origin", tc.origin)
			tc.set(r.Header)
			w := httptest.NewRecorder()
			handler.ServeHTTP(w, r)
			if w.Code != tc.status || called || body.reads != 0 {
				t.Errorf("response=%d handler_called=%t body_reads=%d, want status=%d and denial before handler and body read", w.Code, called, body.reads, tc.status)
			}
		})
	}
}

func TestIntegratedBoundaryReportsDenialsAndOptInClientIP(t *testing.T) {
	cfg := boundary.Config{
		TrustedProxyCIDRs: []string{"10.0.0.0/8"},
		Hosts:             []string{"feed.example.test"},
		PublicOrigins:     []string{"https://feed.example.test"},
		LogClientIP:       true,
	}
	if s, err := wire.New(wire.WithBoundary(cfg), wire.WithBoundary(cfg)); err == nil || s != nil {
		t.Fatal("accepted duplicate boundary")
	}
	if s, err := wire.New(wire.WithBoundary(boundary.Config{})); err == nil || s != nil {
		t.Fatal("accepted empty boundary")
	}
	var logs bytes.Buffer
	server, err := wire.New(wire.WithBoundary(cfg), wire.WithLogger(slog.New(slog.NewJSONHandler(&logs, nil))))
	if err != nil {
		t.Fatal(err)
	}
	calls := 0
	handler := server.Wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		if r.Host != "feed.example.test" {
			t.Errorf("handler saw host %q", r.Host)
		}
		w.WriteHeader(204)
	}))
	cases := []struct {
		remote, forwarded, origin      string
		status                         int
		source, client, externalOrigin string
	}{
		{"203.0.113.9:443", "", "", 204, "direct", "203.0.113.9", "https://feed.example.test"},
		{"10.0.0.2:443", "203.0.113.7, 10.0.0.1", "", 204, "trusted_proxy", "203.0.113.7", "https://feed.example.test"},
		{"198.51.100.8:443", "192.0.2.77", "", 204, "ignored_forwarding", "198.51.100.8", "https://feed.example.test"},
		{"10.0.0.2:443", "203.0.113.9", "https://outside.test", 403, "trusted_proxy", "203.0.113.9", "https://feed.example.test"},
		{"10.0.0.2:443", "malformed", "", 400, "", "", ""},
	}
	ids := make([]string, len(cases))
	for i, tc := range cases {
		r := httptest.NewRequest("GET", "https://feed.example.test/?token=secret", nil)
		r.RemoteAddr = tc.remote
		if strings.HasPrefix(tc.remote, "10.") {
			r.Host = "internal.test"
			r.Header.Set("X-Forwarded-Host", "feed.example.test")
		}
		if tc.forwarded != "" {
			r.Header.Set("X-Forwarded-For", tc.forwarded)
		}
		if tc.origin != "" {
			r.Header.Set("Origin", tc.origin)
		}
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, r)
		ids[i] = w.Header().Get(app.HeaderFWRequestID)
		if w.Code != tc.status || ids[i] == "" {
			t.Errorf("case %d got %d ID %q, want %d and ID", i, w.Code, ids[i], tc.status)
		}
	}
	if err := server.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	if calls != 3 {
		t.Errorf("got %d dispatches, want 3", calls)
	}
	for _, value := range []string{"secret", "outside.test", "internal.test", "192.0.2.77", "malformed"} {
		if strings.Contains(logs.String(), value) {
			t.Errorf("log exposed %q", value)
		}
	}
	dec := json.NewDecoder(&logs)
	for i, tc := range cases {
		var log struct {
			Source string `json:"peer_source"`
			IP     string `json:"client_ip"`
			Origin string `json:"external_origin"`
			ID     string `json:"request_id"`
			Status int    `json:"status"`
		}
		if err := dec.Decode(&log); err != nil {
			t.Fatal(err)
		}
		if log.Source != tc.source || log.IP != tc.client || log.Origin != tc.externalOrigin || log.ID != ids[i] || log.Status != tc.status {
			t.Errorf("case %d log got %+v, want %s %s %s %s %d", i, log, tc.source, tc.client, tc.externalOrigin, ids[i], tc.status)
		}
	}
	if dec.More() {
		t.Error("unexpected extra access record")
	}
}
