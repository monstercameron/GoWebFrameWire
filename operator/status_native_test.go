//go:build !js || !wasm

package operator

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/monstercameron/GoWebFrameWire/identity"
	wire "github.com/monstercameron/GoWebFrameWire/wire"
)

type statusAuthenticator struct {
	principal identity.Principal
	outcome   identity.Outcome
}

func (a statusAuthenticator) Authenticate(context.Context, identity.Credential, string) (identity.Principal, identity.Outcome) {
	return a.principal, a.outcome
}

func TestStatusHandlerAuthorizationAndScope(t *testing.T) {
	for _, tc := range []struct {
		name       string
		principal  identity.Principal
		credential bool
		access     AccessCheck
		method     string
		target     string
		body       string
		want       int
	}{
		{name: "authorized operator", principal: operatorPrincipal(), credential: true, access: allowApp("feed-a"), method: http.MethodGet, target: "/status", want: http.StatusOK},
		{name: "unauthenticated", principal: operatorPrincipal(), access: allowApp("feed-a"), method: http.MethodGet, target: "/status", want: http.StatusUnauthorized},
		{name: "wrong app", principal: operatorPrincipal(), credential: true, access: allowApp("feed-b"), method: http.MethodGet, target: "/status", want: http.StatusForbidden},
		{name: "wrong role", principal: operatorPrincipalNoRole(), credential: true, access: operatorAccess("feed-a"), method: http.MethodGet, target: "/status", want: http.StatusForbidden},
		{name: "delegated agent", principal: delegatedOperator(), credential: true, access: allowApp("feed-a"), method: http.MethodGet, target: "/status", want: http.StatusForbidden},
		{name: "unsupported method", principal: operatorPrincipal(), credential: true, access: allowApp("feed-a"), method: http.MethodPost, target: "/status", want: http.StatusMethodNotAllowed},
		{name: "query cannot change scope", principal: operatorPrincipal(), credential: true, access: allowApp("feed-a"), method: http.MethodGet, target: "/status?app=feed-b", want: http.StatusBadRequest},
		{name: "body cannot change scope", principal: operatorPrincipal(), credential: true, access: allowApp("feed-a"), method: http.MethodGet, target: "/status", body: `{"application_id":"feed-b"}`, want: http.StatusBadRequest},
	} {
		t.Run(tc.name, func(t *testing.T) {
			handler := newHandler(t, tc.principal, tc.access)
			req := httptest.NewRequest(tc.method, tc.target, strings.NewReader(tc.body))
			if tc.credential {
				req.Header.Set("Authorization", "Bearer operator-secret")
			}
			w := httptest.NewRecorder()
			handler.ServeHTTP(w, req)
			if got := w.Code; got != tc.want {
				t.Fatalf("status = %v, want %v; body %q", got, tc.want, w.Body.String())
			}
			if got := w.Header().Get("Cache-Control"); !strings.Contains(got, "no-store") {
				t.Errorf("Cache-Control = %q, want no-store", got)
			}
			if strings.Contains(w.Body.String(), "provider secret") || strings.Contains(w.Body.String(), "Bearer") {
				t.Errorf("response leaked private text: %q", w.Body.String())
			}
		})
	}
}

func TestStatusHandlerReturnsSafeSnapshotAndNamesHTTPCount(t *testing.T) {
	handler := newHandler(t, operatorPrincipal(), operatorAccess("feed-a"))
	req := httptest.NewRequest(http.MethodGet, "/status", nil)
	req.Header.Set("Authorization", "Bearer operator-secret")
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, req)
	if got := w.Code; got != http.StatusOK {
		t.Fatalf("status = %v, want %v; body %q", got, http.StatusOK, w.Body.String())
	}
	if got := w.Header().Get("Content-Type"); got != "application/json; charset=utf-8" {
		t.Fatalf("Content-Type = %q, want JSON", got)
	}
	var body map[string]json.RawMessage
	if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode status: %v", err)
	}
	if _, ok := body["active_http_requests"]; !ok {
		t.Error("status omitted active_http_requests")
	}
	if _, ok := body["active_streams"]; ok {
		t.Error("status reported active_streams without a real stream count")
	}
	if got := string(body["application_id"]); got != `"feed-a"` {
		t.Errorf("application_id = %s, want %q", got, "feed-a")
	}
	if strings.Contains(w.Body.String(), "operator-secret") || strings.Contains(w.Body.String(), "private provider") {
		t.Errorf("status leaked credential or provider text: %q", w.Body.String())
	}
}

func TestStatusHandlerNeverEchoesCanarySecrets(t *testing.T) {
	const token = "operator-secret"
	const cookie = "SYN_COOKIE_001"
	principal := operatorPrincipal()
	principal.Subject = "SYN_PRIVATE_SUBJECT_003"
	handler := newHandler(t, principal, operatorAccess("feed-a"))
	req := httptest.NewRequest(http.MethodGet, "/status", nil)
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Cookie", "session="+cookie)
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, req)
	if w.Code != http.StatusUnauthorized {
		t.Fatalf("status = %d, want %d for ambiguous credentials; body %q", w.Code, http.StatusUnauthorized, w.Body.String())
	}
	for _, canary := range []string{token, cookie, principal.Subject} {
		if strings.Contains(w.Body.String(), canary) {
			t.Errorf("status response exposed %q: %s", canary, w.Body.String())
		}
	}
}

func TestNewRequiresDeclaredOperation(t *testing.T) {
	server, err := wire.New(wire.WithAuthenticator("web-app", statusAuthenticator{principal: operatorPrincipal(), outcome: identity.Allow()}))
	if err != nil {
		t.Fatal(err)
	}
	op, err := identity.NewOperation("operator.status.read")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := New(server, statusConfig(op, operatorAccess("feed-a"))); err == nil {
		t.Fatal("New error = nil, want undeclared operation rejection")
	}
}

func newHandler(t *testing.T, principal identity.Principal, access AccessCheck) http.Handler {
	t.Helper()
	op, err := identity.NewOperation("operator.status.read")
	if err != nil {
		t.Fatal(err)
	}
	server, err := wire.New(
		wire.WithAuthenticator("web-app", statusAuthenticator{principal: principal, outcome: identity.Allow()}),
		wire.WithOperation(op, func(context.Context, identity.Principal) identity.Outcome { return identity.Allow() }),
	)
	if err != nil {
		t.Fatal(err)
	}
	monitor, err := New(server, statusConfig(op, access))
	if err != nil {
		t.Fatal(err)
	}
	return monitor.Handler()
}

func statusConfig(op identity.Operation, access AccessCheck) Config {
	return Config{ApplicationID: "feed-a", Operation: op, Access: access, Revision: func(context.Context, identity.Principal) (uint64, error) { return 1, nil }}
}

func operatorPrincipal() identity.Principal {
	return identity.Principal{
		Subject: "operator-1", Revision: 1, ClientID: "console", Tenant: "tenant-1", Issuer: "issuer-1",
		Scopes: []string{"operator:read"}, Audience: "web-app", ExpiresAt: time.Now().Add(time.Hour),
	}
}

func operatorPrincipalNoRole() identity.Principal {
	p := operatorPrincipal()
	p.Scopes = []string{"feed:read"}
	return p
}

func delegatedOperator() identity.Principal {
	p := operatorPrincipal()
	p.Delegated = true
	p.GrantID = "agent-grant"
	return p
}

func allowApp(applicationID string) AccessCheck {
	return func(_ context.Context, _ identity.Principal, requested string) identity.Outcome {
		if requested != applicationID {
			return identity.Deny("")
		}
		return identity.Allow()
	}
}

func operatorAccess(applicationID string) AccessCheck {
	return func(_ context.Context, principal identity.Principal, requested string) identity.Outcome {
		if requested != applicationID {
			return identity.Deny("")
		}
		for _, scope := range principal.Scopes {
			if scope == "operator:read" {
				return identity.Allow()
			}
		}
		return identity.Deny("")
	}
}
