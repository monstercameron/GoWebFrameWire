//go:build !js || !wasm

package wire_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/monstercameron/GoWebFrameWire/identity"
	wire "github.com/monstercameron/GoWebFrameWire/wire"
)

type authResult struct {
	principal identity.Principal
	outcome   identity.Outcome
	called    int
	audience  string
}

func (a *authResult) Authenticate(_ context.Context, _ identity.Credential, audience string) (identity.Principal, identity.Outcome) {
	a.called++
	a.audience = audience
	return a.principal, a.outcome
}

type delegationResult struct {
	principal identity.Principal
	outcome   identity.Outcome
	called    int
	user      identity.Principal
	grantID   string
}

func (d *delegationResult) Delegate(_ context.Context, user identity.Principal, grantID string) (identity.Principal, identity.Outcome) {
	d.called++
	d.user = user
	d.grantID = grantID
	return d.principal, d.outcome
}

type admissionResult struct {
	outcome identity.Outcome
	called  int
	user    identity.Principal
}

func (a *admissionResult) check(_ context.Context, user identity.Principal) identity.Outcome {
	a.called++
	a.user = user
	return a.outcome
}

type authorizerResult struct {
	outcome  identity.Outcome
	called   int
	user     identity.Principal
	op       identity.Operation
	resource identity.Resource[string]
}

func (a *authorizerResult) Authorize(_ context.Context, user identity.Principal, op identity.Operation, resource identity.Resource[string]) identity.Outcome {
	a.called++
	a.user = user
	a.op = op
	a.resource = resource
	return a.outcome
}

func authPrincipal() identity.Principal {
	return identity.Principal{
		Subject: "user-1", ClientID: "web-client", Tenant: "tenant-1", Issuer: "issuer-1",
		Scopes: []string{"posts:read", "posts:write"}, Audience: "web-app", GrantID: "grant-1",
		Revision: 7, ExpiresAt: time.Now().Add(time.Hour),
	}
}

func validCredential(t *testing.T) identity.Credential {
	t.Helper()
	credential, err := identity.NewCredential(http.Header{"Authorization": {"Bearer test-token"}})
	if err != nil {
		t.Fatal(err)
	}
	return credential
}

func TestAuthenticateChecksOutcomeAudienceAndExpiry(t *testing.T) {
	for _, tc := range []struct {
		name      string
		principal identity.Principal
		outcome   identity.Outcome
		wantCode  int
	}{
		{name: "provider unauthenticated", principal: authPrincipal(), outcome: identity.Unauthenticated(), wantCode: http.StatusUnauthorized},
		{name: "provider unavailable", principal: authPrincipal(), outcome: identity.Unavailable(), wantCode: http.StatusServiceUnavailable},
		{name: "provider deny", principal: authPrincipal(), outcome: identity.Deny("FW-AUTH-DENIED"), wantCode: http.StatusForbidden},
		{name: "provider allow with mismatched audience", principal: func() identity.Principal { p := authPrincipal(); p.Audience = "other"; return p }(), outcome: identity.Allow(), wantCode: http.StatusUnauthorized},
		{name: "provider allow with expired identity", principal: func() identity.Principal { p := authPrincipal(); p.ExpiresAt = time.Now().Add(-time.Second); return p }(), outcome: identity.Allow(), wantCode: http.StatusUnauthorized},
	} {
		t.Run(tc.name, func(t *testing.T) {
			provider := &authResult{principal: tc.principal, outcome: tc.outcome}
			server, err := wire.New(wire.WithAuthenticator("web-app", provider))
			if err != nil {
				t.Fatal(err)
			}
			credential, err := identity.NewCredential(http.Header{"Authorization": {"Bearer test-token"}})
			if err != nil {
				t.Fatal(err)
			}
			ctx, err := server.Authenticate(context.Background(), credential, "web-app")
			if err == nil {
				t.Fatal("Authenticate error = nil, want rejection")
			}
			if got := httpStatus(err); got != tc.wantCode {
				t.Fatalf("error status = %d, want %d", got, tc.wantCode)
			}
			if ctx != nil {
				t.Fatal("rejected Authenticate context is non-nil")
			}
			if provider.called != 1 || provider.audience != "web-app" {
				t.Fatalf("provider calls/audience = %d/%q, want 1/web-app", provider.called, provider.audience)
			}
		})
	}
}

func TestAuthenticateCopiesPrincipalScopesAndContextIsServerLocal(t *testing.T) {
	p := authPrincipal()
	provider := &authResult{principal: p, outcome: identity.Allow()}
	first, err := wire.New(wire.WithAuthenticator("web-app", provider))
	if err != nil {
		t.Fatal(err)
	}
	second, err := wire.New(wire.WithAuthenticator("web-app", provider), wire.WithDelegator(&delegationResult{principal: p, outcome: identity.Allow()}))
	if err != nil {
		t.Fatal(err)
	}
	credential := validCredential(t)
	ctx, err := first.Authenticate(context.Background(), credential, "web-app")
	if err != nil {
		t.Fatal(err)
	}
	got, ok := identity.From(ctx)
	if !ok {
		t.Fatal("identity.From returned no principal after allow")
	}
	got.Scopes[0] = "mutated"
	again, ok := identity.From(ctx)
	if !ok || again.Scopes[0] != "posts:read" {
		t.Fatalf("stored scopes = %v, want independent original scopes", again.Scopes)
	}
	if _, err := second.Delegate(ctx, "grant-1"); err == nil {
		t.Fatal("second server trusted first server's authenticated context")
	}
}

func TestProtectRejectsContextAuthenticatedByAnotherServer(t *testing.T) {
	op, err := identity.NewOperation("posts.read")
	if err != nil {
		t.Fatal(err)
	}
	provider := &authResult{principal: authPrincipal(), outcome: identity.Allow()}
	first, err := wire.New(wire.WithAuthenticator("web-app", provider))
	if err != nil {
		t.Fatal(err)
	}
	second, err := wire.New(
		wire.WithAuthenticator("web-app", provider),
		wire.WithOperation(op, func(context.Context, identity.Principal) identity.Outcome { return identity.Allow() }),
	)
	if err != nil {
		t.Fatal(err)
	}
	foreign, err := first.Authenticate(context.Background(), validCredential(t), "web-app")
	if err != nil {
		t.Fatal(err)
	}
	called := false
	protected, err := second.Protect(op, http.HandlerFunc(func(http.ResponseWriter, *http.Request) { called = true }))
	if err != nil {
		t.Fatal(err)
	}
	recorder := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodGet, "/posts", nil).WithContext(foreign)
	protected.ServeHTTP(recorder, request)
	if called || recorder.Code != http.StatusUnauthorized {
		t.Fatalf("handler called/status = %t/%d, want false/401", called, recorder.Code)
	}
}

func TestWrapAllowsAnonymousPublicRouteWhenProviderUnavailable(t *testing.T) {
	provider := &authResult{principal: authPrincipal(), outcome: identity.Unavailable()}
	server, err := wire.New(wire.WithAuthenticator("web-app", provider))
	if err != nil {
		t.Fatal(err)
	}
	called := false
	handler := server.Wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		called = true
		if _, ok := identity.From(r.Context()); ok {
			t.Error("unavailable provider identity reached public handler as verified")
		}
		w.WriteHeader(http.StatusOK)
	}))
	recorder := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodGet, "/public", nil)
	request.Header.Set("Authorization", "Bearer broken")
	handler.ServeHTTP(recorder, request)
	if !called || recorder.Code != http.StatusOK {
		t.Fatalf("public handler called/status = %t/%d, want true/200", called, recorder.Code)
	}
}

func TestProtectRejectsBeforeReadingBodyAndMapsAdmission(t *testing.T) {
	op, err := identity.NewOperation("posts.create")
	if err != nil {
		t.Fatal(err)
	}
	provider := &authResult{principal: authPrincipal(), outcome: identity.Allow()}
	admission := &admissionResult{outcome: identity.Deny("FW-AUTH-DENIED")}
	server, err := wire.New(wire.WithAuthenticator("web-app", provider), wire.WithOperation(op, admission.check))
	if err != nil {
		t.Fatal(err)
	}
	called := false
	protected, err := server.Protect(op, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		called = true
		w.WriteHeader(http.StatusNoContent)
	}))
	if err != nil {
		t.Fatal(err)
	}
	body := &countingBody{reader: strings.NewReader("must-not-be-read")}
	request := httptest.NewRequest(http.MethodPost, "/posts", nil)
	request.Body = body
	request.Header.Set("Authorization", "Bearer valid")
	recorder := httptest.NewRecorder()
	server.Wrap(protected).ServeHTTP(recorder, request)
	if called || body.reads != 0 {
		t.Fatalf("handler called/body reads = %t/%d, want false/0", called, body.reads)
	}
	if got := recorder.Code; got != http.StatusForbidden {
		t.Fatalf("status = %d, want 403", got)
	}
	if admission.called != 1 || admission.user.Subject != "user-1" {
		t.Fatalf("admission calls/principal = %d/%q, want 1/user-1", admission.called, admission.user.Subject)
	}
}

func TestOperationAdmissionRejectsMissingDuplicateAndUnknownRules(t *testing.T) {
	op, err := identity.NewOperation("posts.read")
	if err != nil {
		t.Fatal(err)
	}
	allow := func(context.Context, identity.Principal) identity.Outcome { return identity.Allow() }
	if _, err := wire.New(wire.WithOperation(op, nil)); err == nil {
		t.Fatal("New with a missing admission check succeeded")
	}
	if _, err := wire.New(wire.WithOperation(op, allow), wire.WithOperation(op, allow)); err == nil {
		t.Fatal("New with duplicate operation checks succeeded")
	}
	server, err := wire.New(
		wire.WithAuthenticator("web-app", &authResult{principal: authPrincipal(), outcome: identity.Allow()}),
		wire.WithOperation(op, allow),
	)
	if err != nil {
		t.Fatal(err)
	}
	unknown, err := identity.NewOperation("posts.unknown")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := server.Protect(unknown, http.HandlerFunc(func(http.ResponseWriter, *http.Request) {})); err == nil {
		t.Fatal("Protect accepted an unknown operation")
	}
}

func TestProtectMapsAuthenticationFailuresBeforeReadingBody(t *testing.T) {
	op, err := identity.NewOperation("posts.update")
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name     string
		outcome  identity.Outcome
		wantCode int
	}{
		{name: "missing identity", outcome: identity.Unauthenticated(), wantCode: http.StatusUnauthorized},
		{name: "denied identity", outcome: identity.Deny("FW-AUTH-DENIED"), wantCode: http.StatusForbidden},
		{name: "provider unavailable", outcome: identity.Unavailable(), wantCode: http.StatusServiceUnavailable},
		{name: "invalid outcome", outcome: identity.Outcome{}, wantCode: http.StatusServiceUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			provider := &authResult{principal: authPrincipal(), outcome: tc.outcome}
			server, err := wire.New(wire.WithAuthenticator("web-app", provider), wire.WithOperation(op, func(context.Context, identity.Principal) identity.Outcome { return identity.Allow() }))
			if err != nil {
				t.Fatal(err)
			}
			called := false
			protected, err := server.Protect(op, http.HandlerFunc(func(http.ResponseWriter, *http.Request) { called = true }))
			if err != nil {
				t.Fatal(err)
			}
			body := &countingBody{reader: strings.NewReader("must-not-be-read")}
			request := httptest.NewRequest(http.MethodPut, "/posts/1", nil)
			request.Body = body
			request.Header.Set("Authorization", "Bearer supplied")
			recorder := httptest.NewRecorder()
			server.Wrap(protected).ServeHTTP(recorder, request)
			if called || body.reads != 0 {
				t.Fatalf("handler called/body reads = %t/%d, want false/0", called, body.reads)
			}
			if got := recorder.Code; got != tc.wantCode {
				t.Fatalf("status = %d, want %d", got, tc.wantCode)
			}
		})
	}
}

func TestProtectRejectsUnsafeCookieWithoutOriginBeforeBodyRead(t *testing.T) {
	op, err := identity.NewOperation("posts.create")
	if err != nil {
		t.Fatal(err)
	}
	provider := &authResult{principal: authPrincipal(), outcome: identity.Allow()}
	server, err := wire.New(wire.WithAuthenticator("web-app", provider), wire.WithOperation(op, func(context.Context, identity.Principal) identity.Outcome { return identity.Allow() }))
	if err != nil {
		t.Fatal(err)
	}
	called := false
	protected, err := server.Protect(op, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		called = true
		w.WriteHeader(http.StatusNoContent)
	}))
	if err != nil {
		t.Fatal(err)
	}
	body := &countingBody{reader: strings.NewReader("must-not-be-read")}
	request := httptest.NewRequest(http.MethodPost, "/posts", nil)
	request.Body = body
	request.Header.Set("Cookie", "session=opaque")
	recorder := httptest.NewRecorder()
	server.Wrap(protected).ServeHTTP(recorder, request)
	if called || body.reads != 0 {
		t.Fatalf("handler called/body reads = %t/%d, want false/0", called, body.reads)
	}
	if got := recorder.Code; got != http.StatusForbidden {
		t.Fatalf("status = %d, want 403", got)
	}
}

func TestDelegateRequiresMatchingNarrowGrantAndCannotRedelegate(t *testing.T) {
	base := authPrincipal()
	child := base
	child.Scopes = []string{"posts:read"}
	child.ExpiresAt = time.Now().Add(30 * time.Minute)
	delegator := &delegationResult{principal: child, outcome: identity.Allow()}
	server, err := wire.New(wire.WithAuthenticator("web-app", &authResult{principal: base, outcome: identity.Allow()}), wire.WithDelegator(delegator))
	if err != nil {
		t.Fatal(err)
	}
	credential := validCredential(t)
	ctx, err := server.Authenticate(context.Background(), credential, "web-app")
	if err != nil {
		t.Fatal(err)
	}
	delegated, err := server.Delegate(ctx, "grant-1")
	if err != nil {
		t.Fatal(err)
	}
	p, ok := identity.From(delegated)
	if !ok || !p.Delegated || p.Subject != base.Subject || p.Issuer != base.Issuer || p.Tenant != base.Tenant || p.Audience != base.Audience || p.ClientID != base.ClientID || p.GrantID != "grant-1" {
		t.Fatalf("delegated principal = %#v, verified = %t", p, ok)
	}
	if !slices.Equal(p.Scopes, child.Scopes) || !p.ExpiresAt.Before(base.ExpiresAt) {
		t.Fatalf("delegated scopes/expiry = %v/%v, want narrowed scopes and earlier expiry", p.Scopes, p.ExpiresAt)
	}
	if delegator.called != 1 || delegator.grantID != "grant-1" || delegator.user.Subject != base.Subject {
		t.Fatalf("delegator call = %d, grant/user = %q/%q", delegator.called, delegator.grantID, delegator.user.Subject)
	}
	if _, err := server.Delegate(delegated, "grant-2"); err == nil {
		t.Fatal("nested delegation succeeded")
	}
}

func TestDelegateRejectsGrantMismatchAndExpandedIdentity(t *testing.T) {
	base := authPrincipal()
	for _, tc := range []struct {
		name   string
		mutate func(*identity.Principal)
	}{
		{name: "subject", mutate: func(p *identity.Principal) { p.Subject = "other" }},
		{name: "issuer", mutate: func(p *identity.Principal) { p.Issuer = "other" }},
		{name: "tenant", mutate: func(p *identity.Principal) { p.Tenant = "other" }},
		{name: "audience", mutate: func(p *identity.Principal) { p.Audience = "other" }},
		{name: "client", mutate: func(p *identity.Principal) { p.ClientID = "other" }},
		{name: "grant", mutate: func(p *identity.Principal) { p.GrantID = "other" }},
		{name: "scope expansion", mutate: func(p *identity.Principal) { p.Scopes = append(p.Scopes, "admin") }},
		{name: "expiry extension", mutate: func(p *identity.Principal) { p.ExpiresAt = base.ExpiresAt.Add(time.Hour) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			child := base
			child.Scopes = slices.Clone(base.Scopes)
			child.ExpiresAt = base.ExpiresAt.Add(-time.Minute)
			tc.mutate(&child)
			delegator := &delegationResult{principal: child, outcome: identity.Allow()}
			server, err := wire.New(wire.WithAuthenticator("web-app", &authResult{principal: base, outcome: identity.Allow()}), wire.WithDelegator(delegator))
			if err != nil {
				t.Fatal(err)
			}
			ctx, err := server.Authenticate(context.Background(), validCredential(t), "web-app")
			if err != nil {
				t.Fatal(err)
			}
			if _, err := server.Delegate(ctx, "grant-1"); err == nil {
				t.Fatal("Delegate error = nil, want invalid grant rejection")
			}
		})
	}
}

func TestRequireChecksVerifiedIdentityTenantAndOperation(t *testing.T) {
	op, err := identity.NewOperation("posts.read")
	if err != nil {
		t.Fatal(err)
	}
	principal := authPrincipal()
	server, err := wire.New(wire.WithAuthenticator("web-app", &authResult{principal: principal, outcome: identity.Allow()}))
	if err != nil {
		t.Fatal(err)
	}
	ctx, err := server.Authenticate(context.Background(), validCredential(t), "web-app")
	if err != nil {
		t.Fatal(err)
	}
	policy := &authorizerResult{outcome: identity.Allow()}
	if err := identity.Require(ctx, op, identity.Resource[string]{Tenant: "tenant-1", Value: "post-1"}, policy); err != nil {
		t.Fatal(err)
	}
	if policy.called != 1 || policy.user.Subject != principal.Subject || policy.op != op || policy.resource.Value != "post-1" {
		t.Fatalf("authorizer received calls/user/op/resource = %d/%q/%q/%q", policy.called, policy.user.Subject, policy.op.Name(), policy.resource.Value)
	}
	if err := identity.Require(ctx, op, identity.Resource[string]{Tenant: "other", Value: "post-2"}, policy); err == nil || httpStatus(err) != http.StatusForbidden {
		t.Fatalf("cross-tenant Require error = %v, want 403", err)
	}
	if err := identity.Require(context.Background(), op, identity.Resource[string]{Tenant: "tenant-1"}, policy); err == nil || httpStatus(err) != http.StatusUnauthorized {
		t.Fatalf("anonymous Require error = %v, want 401", err)
	}
}

type countingBody struct {
	reader *strings.Reader
	reads  int
}

func (b *countingBody) Read(p []byte) (int, error) { b.reads++; return b.reader.Read(p) }
func (b *countingBody) Close() error               { return nil }

func httpStatus(err error) int {
	if status, ok := err.(interface{ HTTPStatus() int }); ok {
		return status.HTTPStatus()
	}
	return 0
}
