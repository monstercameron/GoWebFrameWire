package mcp

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/monstercameron/GoWebFrameWire/identity"
	wire "github.com/monstercameron/GoWebFrameWire/wire"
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

// signedResourceAuthenticator is an app-owned verifier fixture. It validates
// the signed claims before projecting them into Wire's single-audience
// Principal, so a multi-audience token cannot be hidden by that projection.
type signedResourceAuthenticator struct{ key []byte }

type resourceClaims struct {
	Issuer   string   `json:"iss"`
	Audience []string `json:"aud"`
	Subject  string   `json:"sub"`
	Tenant   string   `json:"tenant"`
	Client   string   `json:"client"`
	Grant    string   `json:"grant"`
	Scopes   []string `json:"scope"`
	Expiry   int64    `json:"exp"`
}

func (a signedResourceAuthenticator) Authenticate(_ context.Context, credential identity.Credential, audience string) (identity.Principal, identity.Outcome) {
	parts := strings.Split(strings.TrimPrefix(credential.Header().Get("Authorization"), "Bearer "), ".")
	if len(parts) != 2 {
		return identity.Principal{}, identity.Unauthenticated()
	}
	payload, err := base64.RawURLEncoding.DecodeString(parts[0])
	if err != nil {
		return identity.Principal{}, identity.Unauthenticated()
	}
	signature, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return identity.Principal{}, identity.Unauthenticated()
	}
	mac := hmac.New(sha256.New, a.key)
	_, _ = mac.Write([]byte(parts[0]))
	if !hmac.Equal(signature, mac.Sum(nil)) {
		return identity.Principal{}, identity.Unauthenticated()
	}
	var claims resourceClaims
	if err := json.Unmarshal(payload, &claims); err != nil || len(claims.Audience) != 1 || claims.Audience[0] != audience || claims.Expiry <= time.Now().Unix() {
		return identity.Principal{}, identity.Unauthenticated()
	}
	return identity.Principal{
		Subject: claims.Subject, Tenant: claims.Tenant, ClientID: claims.Client,
		Issuer: claims.Issuer, Audience: claims.Audience[0], GrantID: claims.Grant, Scopes: claims.Scopes,
		Revision: 1, Delegated: true, ExpiresAt: time.Unix(claims.Expiry, 0),
	}, identity.Allow()
}

func TestProtectEnforcesSignedExactAudienceForSameIssuerAndHost(t *testing.T) {
	key := []byte("test-only-resource-signing-key")
	const applicationResource = "https://mcp.example.test/app"
	verifier := signedResourceAuthenticator{key: key}
	server, err := wire.New(wire.WithAuthenticator(testResource, verifier))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := server.Shutdown(context.Background()); err != nil {
			t.Errorf("wire.Shutdown: %v", err)
		}
	})
	u, _ := url.Parse(testResource)
	var calls int
	mcpHandler, err := protect(ResourceConfig{
		URL: u, ApplicationAudience: applicationResource, Issuers: []string{"https://auth.example.test"},
		Origins: []string{"https://app.example.test"},
	}, server, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls++
		w.WriteHeader(http.StatusNoContent)
	}))
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	mux.Handle("/mcp", mcpHandler)
	mux.HandleFunc("/app", func(w http.ResponseWriter, r *http.Request) {
		credential, err := identity.NewCredential(r.Header)
		if err != nil {
			http.Error(w, "authentication required", http.StatusUnauthorized)
			return
		}
		principal, outcome := verifier.Authenticate(r.Context(), credential, applicationResource)
		if err := outcome.Err(); err != nil {
			http.Error(w, "authentication required", http.StatusUnauthorized)
			return
		}
		if principal.Issuer != "https://auth.example.test" {
			http.Error(w, "authentication required", http.StatusUnauthorized)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
	ingress := httptest.NewTLSServer(mux)
	t.Cleanup(ingress.Close)
	for _, tc := range []struct {
		name      string
		audiences []string
		issuer    string
		expiry    time.Time
		wantMCP   int
		wantApp   int
	}{
		{name: "MCP token only at MCP resource", audiences: []string{testResource}, issuer: "https://auth.example.test", expiry: time.Now().Add(time.Minute), wantMCP: http.StatusNoContent, wantApp: http.StatusUnauthorized},
		{name: "application token only at app resource", audiences: []string{applicationResource}, issuer: "https://auth.example.test", expiry: time.Now().Add(time.Minute), wantMCP: http.StatusUnauthorized, wantApp: http.StatusNoContent},
		{name: "dual audience rejected at both endpoints", audiences: []string{testResource, applicationResource}, issuer: "https://auth.example.test", expiry: time.Now().Add(time.Minute), wantMCP: http.StatusUnauthorized, wantApp: http.StatusUnauthorized},
		{name: "expired token rejected at both endpoints", audiences: []string{testResource}, issuer: "https://auth.example.test", expiry: time.Now().Add(-time.Minute), wantMCP: http.StatusUnauthorized, wantApp: http.StatusUnauthorized},
		{name: "untrusted issuer", audiences: []string{testResource}, issuer: "https://other.example.test", expiry: time.Now().Add(time.Minute), wantMCP: http.StatusUnauthorized, wantApp: http.StatusUnauthorized},
	} {
		t.Run(tc.name, func(t *testing.T) {
			token := signResourceToken(t, key, resourceClaims{
				Issuer: tc.issuer, Audience: tc.audiences, Subject: "alice", Tenant: "tenant-a",
				Client: "client-a", Grant: "grant-a", Expiry: tc.expiry.Unix(),
			})
			for _, endpoint := range []struct {
				path string
				want int
			}{{"/mcp", tc.wantMCP}, {"/app", tc.wantApp}} {
				req, err := http.NewRequest(http.MethodPost, ingress.URL+endpoint.path, nil)
				if err != nil {
					t.Fatal(err)
				}
				req.Host = "mcp.example.test"
				req.Header.Set("Origin", "https://app.example.test")
				req.Header.Set("Authorization", "Bearer "+token)
				response, err := ingress.Client().Do(req)
				if err != nil {
					t.Fatal(err)
				}
				response.Body.Close()
				if response.StatusCode != endpoint.want {
					t.Fatalf("%s status = %d, want %d", endpoint.path, response.StatusCode, endpoint.want)
				}
			}
		})
	}
	if calls != 1 {
		t.Fatalf("MCP downstream calls = %d, want only the MCP audience", calls)
	}
}

func signResourceToken(t *testing.T, key []byte, claims resourceClaims) string {
	t.Helper()
	payload, err := json.Marshal(claims)
	if err != nil {
		t.Fatal(err)
	}
	encoded := base64.RawURLEncoding.EncodeToString(payload)
	mac := hmac.New(sha256.New, key)
	_, _ = mac.Write([]byte(encoded))
	return encoded + "." + base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
}
