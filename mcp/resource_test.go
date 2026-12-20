package mcp

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	wire "github.com/monstercameron/GoWebFrameWire"
	"github.com/monstercameron/GoWebFrameWire/identity"
)

const testResource = "https://mcp.example.test/mcp"

type resourceAuthenticator struct {
	principal identity.Principal
	outcome   identity.Outcome
	called    int
	audience  string
}

func (a *resourceAuthenticator) Authenticate(_ context.Context, credential identity.Credential, audience string) (identity.Principal, identity.Outcome) {
	a.called++
	a.audience = audience
	if credential.Header().Get("Authorization") != "Bearer good-token" {
		return identity.Principal{}, identity.Unauthenticated()
	}
	return a.principal, a.outcome
}

func resourcePrincipal() identity.Principal {
	return identity.Principal{
		Subject: "subject-1", Tenant: "tenant-1", ClientID: "client-1", Issuer: "https://auth.example.test",
		Audience: testResource, GrantID: "grant-1", Revision: 4, Delegated: true,
		ExpiresAt: time.Now().Add(time.Hour),
	}
}

func newResourceHandler(t *testing.T, principal identity.Principal, next http.Handler, allowMissingOrigin ...bool) (http.Handler, *resourceAuthenticator) {
	t.Helper()
	auth := &resourceAuthenticator{principal: principal, outcome: identity.Allow()}
	s, err := wire.New(wire.WithAuthenticator(testResource, auth))
	if err != nil {
		t.Fatalf("wire.New: %v", err)
	}
	t.Cleanup(func() {
		if err := s.Shutdown(context.Background()); err != nil {
			t.Errorf("wire.Shutdown: %v", err)
		}
	})
	u, err := url.Parse(testResource)
	if err != nil {
		t.Fatal(err)
	}
	allowOrigin := len(allowMissingOrigin) == 1 && allowMissingOrigin[0]
	handler, err := protect(ResourceConfig{
		URL: u, ApplicationAudience: "web-app", Issuers: []string{"https://auth.example.test"},
		Origins: []string{"https://app.example.test"}, AllowMissingOrigin: allowOrigin,
	}, s, next)
	if err != nil {
		t.Fatalf("protect: %v", err)
	}
	return handler, auth
}

func TestProtectAllowsMissingOriginOnlyWhenConfigured(t *testing.T) {
	handler, _ := newResourceHandler(t, resourcePrincipal(), http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}), true)
	r := httptest.NewRequest(http.MethodGet, testResource, nil)
	r.Header.Set("Authorization", "Bearer good-token")
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, r)
	if w.Code != http.StatusNoContent {
		t.Fatalf("status = %d, want %d", w.Code, http.StatusNoContent)
	}
}

func TestProtectPreservesProviderUnavailableStatus(t *testing.T) {
	principal := resourcePrincipal()
	auth := &resourceAuthenticator{principal: principal, outcome: identity.Unavailable()}
	s, err := wire.New(wire.WithAuthenticator(testResource, auth))
	if err != nil {
		t.Fatalf("wire.New: %v", err)
	}
	t.Cleanup(func() {
		if err := s.Shutdown(context.Background()); err != nil {
			t.Errorf("wire.Shutdown: %v", err)
		}
	})
	u, _ := url.Parse(testResource)
	handler, err := protect(ResourceConfig{URL: u, ApplicationAudience: "web-app", Issuers: []string{"https://auth.example.test"}, Origins: []string{"https://app.example.test"}}, s, http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		t.Fatal("unavailable authentication reached downstream handler")
	}))
	if err != nil {
		t.Fatalf("protect: %v", err)
	}
	r := httptest.NewRequest(http.MethodGet, testResource, nil)
	r.Header.Set("Authorization", "Bearer good-token")
	r.Header.Set("Origin", "https://app.example.test")
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, r)
	if w.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want %d", w.Code, http.StatusServiceUnavailable)
	}
}

func TestProtectServesResourceMetadata(t *testing.T) {
	handler, auth := newResourceHandler(t, resourcePrincipal(), http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		t.Fatal("metadata request reached downstream handler")
	}))
	r := httptest.NewRequest(http.MethodGet, "https://mcp.example.test/.well-known/oauth-protected-resource/mcp", nil)
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, r)
	if w.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d", w.Code, http.StatusOK)
	}
	var got protectedResourceMetadata
	if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil {
		t.Fatalf("decode metadata: %v", err)
	}
	want := protectedResourceMetadata{Resource: testResource, AuthorizationServers: []string{"https://auth.example.test"}}
	if got.Resource != want.Resource || strings.Join(got.AuthorizationServers, ",") != strings.Join(want.AuthorizationServers, ",") {
		t.Fatalf("metadata = %#v, want %#v", got, want)
	}
	if auth.called != 0 {
		t.Fatalf("authenticator calls = %d, want 0", auth.called)
	}
}

func TestProtectAuthenticatesAndStripsCredentials(t *testing.T) {
	var downstream int
	var leaked bool
	handler, auth := newResourceHandler(t, resourcePrincipal(), http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		downstream++
		leaked = r.Header.Get("Authorization") != "" || r.Header.Get("Cookie") != ""
		w.WriteHeader(http.StatusNoContent)
	}))
	r := httptest.NewRequest(http.MethodPost, testResource, nil)
	r.Header.Set("Origin", "https://app.example.test")
	r.Header.Set("Authorization", "Bearer good-token")
	r.Header.Set("Cookie", "session=must-not-be-used")
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, r)
	if w.Code != http.StatusUnauthorized {
		t.Fatalf("cookie plus bearer status = %d, want %d", w.Code, http.StatusUnauthorized)
	}
	if downstream != 0 {
		t.Fatalf("downstream calls = %d, want 0", downstream)
	}
	r = httptest.NewRequest(http.MethodPost, testResource, nil)
	r.Header.Set("Origin", "https://app.example.test")
	r.Header.Set("Authorization", "Bearer good-token")
	w = httptest.NewRecorder()
	handler.ServeHTTP(w, r)
	if w.Code != http.StatusNoContent || auth.audience != testResource {
		t.Fatalf("status/audience = %d/%q, want %d/%q", w.Code, auth.audience, http.StatusNoContent, testResource)
	}
	if downstream != 1 || leaked {
		t.Fatalf("downstream calls/leaked credentials = %d/%t, want 1/false", downstream, leaked)
	}
}

func TestProtectRejectsOriginCredentialsAndIncompleteIdentity(t *testing.T) {
	tests := []struct {
		name       string
		principal  identity.Principal
		origin     string
		authority  string
		credential string
		want       int
	}{
		{name: "wrong origin", principal: resourcePrincipal(), origin: "https://evil.example.test", credential: "Bearer good-token", want: http.StatusForbidden},
		{name: "missing origin policy", principal: resourcePrincipal(), credential: "Bearer good-token", want: http.StatusForbidden},
		{name: "malformed bearer", principal: resourcePrincipal(), origin: "https://app.example.test", credential: "Bearer bad token", want: http.StatusUnauthorized},
		{name: "wrong audience", principal: func() identity.Principal {
			p := resourcePrincipal()
			p.Audience = "https://other.example.test/mcp"
			return p
		}(), origin: "https://app.example.test", credential: "Bearer good-token", want: http.StatusUnauthorized},
		{name: "not delegated", principal: func() identity.Principal { p := resourcePrincipal(); p.Delegated = false; return p }(), origin: "https://app.example.test", credential: "Bearer good-token", want: http.StatusUnauthorized},
		{name: "missing subject", principal: func() identity.Principal { p := resourcePrincipal(); p.Subject = ""; return p }(), origin: "https://app.example.test", credential: "Bearer good-token", want: http.StatusUnauthorized},
		{name: "missing tenant", principal: func() identity.Principal { p := resourcePrincipal(); p.Tenant = ""; return p }(), origin: "https://app.example.test", credential: "Bearer good-token", want: http.StatusUnauthorized},
		{name: "missing client", principal: func() identity.Principal { p := resourcePrincipal(); p.ClientID = ""; return p }(), origin: "https://app.example.test", credential: "Bearer good-token", want: http.StatusUnauthorized},
		{name: "missing grant", principal: func() identity.Principal { p := resourcePrincipal(); p.GrantID = ""; return p }(), origin: "https://app.example.test", credential: "Bearer good-token", want: http.StatusUnauthorized},
		{name: "missing revision", principal: func() identity.Principal { p := resourcePrincipal(); p.Revision = 0; return p }(), origin: "https://app.example.test", credential: "Bearer good-token", want: http.StatusUnauthorized},
		{name: "untrusted issuer", principal: func() identity.Principal { p := resourcePrincipal(); p.Issuer = "issuer-2"; return p }(), origin: "https://app.example.test", credential: "Bearer good-token", want: http.StatusUnauthorized},
		{name: "wrong host", principal: resourcePrincipal(), origin: "https://app.example.test", authority: "other.example.test", credential: "Bearer good-token", want: http.StatusNotFound},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			handler, _ := newResourceHandler(t, tc.principal, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(http.StatusNoContent)
			}))
			r := httptest.NewRequest(http.MethodGet, testResource, nil)
			if tc.authority != "" {
				r.Host = tc.authority
			}
			if tc.origin != "" {
				r.Header.Set("Origin", tc.origin)
			}
			if tc.credential != "" {
				r.Header.Set("Authorization", tc.credential)
			}
			w := httptest.NewRecorder()
			handler.ServeHTTP(w, r)
			if w.Code != tc.want {
				t.Fatalf("status = %d, want %d", w.Code, tc.want)
			}
			if tc.want == http.StatusUnauthorized && !strings.Contains(w.Header().Get("WWW-Authenticate"), "resource_metadata=") {
				t.Fatalf("WWW-Authenticate = %q, want resource metadata challenge", w.Header().Get("WWW-Authenticate"))
			}
		})
	}
}

func TestProtectFreezesTrustConfiguration(t *testing.T) {
	p := resourcePrincipal()
	auth := &resourceAuthenticator{principal: p, outcome: identity.Allow()}
	s, err := wire.New(wire.WithAuthenticator(testResource, auth))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := s.Shutdown(context.Background()); err != nil {
			t.Error(err)
		}
	})
	u, err := url.Parse(testResource)
	if err != nil {
		t.Fatal(err)
	}
	cfg := ResourceConfig{URL: u, ApplicationAudience: "app", Issuers: []string{p.Issuer}, Origins: []string{"https://app.example.test"}}
	h, err := protect(cfg, s, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if len(headerValues(r.Header, "Authorization")) != 0 || len(headerValues(r.Header, "Proxy-Authorization")) != 0 {
			t.Error("credential reached tool handler")
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	if err != nil {
		t.Fatal(err)
	}
	cfg.URL.Host = "untrusted.example.test"
	cfg.Origins[0] = "https://other.example.test"
	cfg.Issuers[0] = "https://other.example.test"
	for _, tc := range []struct {
		origin string
		want   int
	}{{"https://app.example.test", 204}, {cfg.Origins[0], 403}} {
		r := httptest.NewRequest(http.MethodPost, testResource, nil)
		r.Header.Set("Origin", tc.origin)
		r.Header.Set("Authorization", "Bearer good-token")
		r.Header.Set("Proxy-Authorization", "Bearer proxy")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != tc.want {
			t.Fatalf("origin %q got %d, want %d", tc.origin, w.Code, tc.want)
		}
	}
}

func TestProtectRejectsInvalidConfig(t *testing.T) {
	next := http.HandlerFunc(func(http.ResponseWriter, *http.Request) {})
	s, err := wire.New()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := s.Shutdown(context.Background()); err != nil {
			t.Errorf("wire.Shutdown: %v", err)
		}
	})
	baseURL, _ := url.Parse(testResource)
	for _, tc := range []struct {
		name string
		edit func(*ResourceConfig)
	}{
		{name: "missing application audience", edit: func(c *ResourceConfig) { c.ApplicationAudience = "" }},
		{name: "same application audience", edit: func(c *ResourceConfig) { c.ApplicationAudience = testResource }},
		{name: "non https", edit: func(c *ResourceConfig) { c.URL.Scheme = "http" }},
		{name: "query", edit: func(c *ResourceConfig) { c.URL.RawQuery = "x=1" }},
		{name: "unclean path", edit: func(c *ResourceConfig) { c.URL.Path = "/a/../mcp" }},
		{name: "invalid issuer", edit: func(c *ResourceConfig) { c.Issuers = []string{"http://auth.example.test"} }},
		{name: "missing issuer", edit: func(c *ResourceConfig) { c.Issuers = nil }},
		{name: "noncanonical origin", edit: func(c *ResourceConfig) { c.Origins = []string{"https://app.example.test/"} }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			u := *baseURL
			cfg := ResourceConfig{URL: &u, ApplicationAudience: "web-app", Issuers: []string{"https://auth.example.test"}, Origins: []string{"https://app.example.test"}}
			tc.edit(&cfg)
			if _, err := protect(cfg, s, next); err == nil {
				t.Fatal("protect error = nil, want configuration error")
			}
		})
	}
}
