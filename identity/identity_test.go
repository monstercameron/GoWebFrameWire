package identity

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/monstercameron/GoWebFrameWerks/fwerr"
	"github.com/monstercameron/GoWebFrameWire/internal/authctx"
)

func TestOutcomeErrFailsClosed(t *testing.T) {
	cases := []struct {
		name   string
		result Outcome
		status int
	}{
		{name: "zero", status: http.StatusServiceUnavailable},
		{name: "allow", result: Allow()},
		{name: "deny", result: Deny(fwerr.Code("APP-DENIED")), status: http.StatusForbidden},
		{name: "unavailable", result: Unavailable(), status: http.StatusServiceUnavailable},
		{name: "unauthenticated", result: Unauthenticated(), status: http.StatusUnauthorized},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.result.Err()
			if tc.status == 0 {
				if err != nil {
					t.Fatalf("Err() = %v, want nil", err)
				}
				return
			}
			if err == nil {
				t.Fatal("Err() = nil, want failure")
			}
			statusErr, ok := err.(interface{ HTTPStatus() int })
			if !ok || statusErr.HTTPStatus() != tc.status {
				t.Fatalf("HTTP status = %v, want %d", statusErr, tc.status)
			}
		})
	}
}

func TestCredentialCopiesAndRedacts(t *testing.T) {
	const secret = "SYN_BEARER_002"
	header := http.Header{"Authorization": []string{"Bearer " + secret}, "X-Ignored": []string{"private"}}
	credential, err := NewCredential(header)
	if err != nil {
		t.Fatal(err)
	}
	header.Set("Authorization", "changed")
	got := credential.Header()
	if got.Get("Authorization") != "Bearer "+secret || got.Get("X-Ignored") != "" {
		t.Fatalf("Header() = %v, want only copied authorization", got)
	}
	got.Set("Authorization", "mutated")
	if credential.Header().Get("Authorization") != "Bearer "+secret {
		t.Fatal("Header() exposed mutable credential storage")
	}
	if text := fmt.Sprintf("%v %#v", credential, credential); strings.Contains(text, secret) {
		t.Fatalf("formatted credential leaked secret: %q", text)
	}
}

func TestCredentialRejectsAmbiguity(t *testing.T) {
	cases := []struct {
		name   string
		header http.Header
	}{
		{name: "duplicate authorization", header: http.Header{"Authorization": []string{"Bearer a", "Bearer b"}}},
		{name: "case ambiguous authorization", header: http.Header{"Authorization": []string{"Bearer a"}, "authorization": []string{"Bearer b"}}},
		{name: "cookie and bearer", header: http.Header{"Cookie": []string{"session=a"}, "Authorization": []string{"Bearer b"}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := NewCredential(tc.header); err == nil {
				t.Fatal("NewCredential() error = nil, want ambiguous credentials error")
			}
		})
	}
}

type post struct{ id string }

type postAuthorizer struct {
	calls int
	allow bool
}

func (a *postAuthorizer) Authorize(_ context.Context, _ Principal, _ Operation, _ Resource[post]) Outcome {
	a.calls++
	if a.allow {
		return Allow()
	}
	return Deny(fwerr.Code("APP-DENIED"))
}

func TestRequireChecksTenantBeforePolicy(t *testing.T) {
	p := livePrincipal("tenant-north")
	ctx := authctx.With(context.Background(), p)
	op, err := NewOperation("feed.post.read")
	if err != nil {
		t.Fatal(err)
	}
	policy := &postAuthorizer{allow: true}
	resource := Resource[post]{Tenant: "tenant-south", Value: post{id: "post-syn-0081"}}
	err = Require(ctx, op, resource, policy)
	if err == nil || httpStatus(t, err) != http.StatusForbidden {
		t.Fatalf("Require() error = %v, want HTTP 403", err)
	}
	if policy.calls != 0 {
		t.Fatalf("policy calls = %d, want 0 for tenant mismatch", policy.calls)
	}
	resource.Tenant = "tenant-north"
	if err := Require(ctx, op, resource, policy); err != nil {
		t.Fatalf("Require() error = %v, want nil for allow", err)
	}
	if policy.calls != 1 {
		t.Fatalf("policy calls = %d, want 1", policy.calls)
	}
}

func TestRequireFailsClosed(t *testing.T) {
	op, err := NewOperation("feed.post.read")
	if err != nil {
		t.Fatal(err)
	}
	resource := Resource[post]{Tenant: "tenant-north"}
	if err := Require(context.Background(), op, resource, &postAuthorizer{allow: true}); httpStatus(t, err) != http.StatusUnauthorized {
		t.Fatalf("Require() error = %v, want HTTP 401", err)
	}
	ctx := authctx.With(context.Background(), livePrincipal("tenant-north"))
	if err := Require(ctx, op, resource, nil); httpStatus(t, err) != http.StatusServiceUnavailable {
		t.Fatalf("Require() error = %v, want HTTP 503 for missing policy", err)
	}
	if err := Require(ctx, op, resource, nilAuthorizer{}); httpStatus(t, err) != http.StatusServiceUnavailable {
		t.Fatalf("Require() error = %v, want HTTP 503 for zero outcome", err)
	}
}

type nilAuthorizer struct{}

func (nilAuthorizer) Authorize(context.Context, Principal, Operation, Resource[post]) Outcome {
	return Outcome{}
}

func TestFromCopiesScopesAndChecksExpiry(t *testing.T) {
	p := livePrincipal("tenant-north")
	p.Scopes = []string{"feed:read", "feed:write"}
	ctx := authctx.With(context.Background(), p)
	got, ok := From(ctx)
	if !ok {
		t.Fatal("From() ok = false, want live principal")
	}
	got.Scopes[0] = "changed"
	again, ok := From(ctx)
	if !ok || again.Scopes[0] != "feed:read" {
		t.Fatalf("stored scopes after caller mutation = %v, want original scopes", again.Scopes)
	}
	expired := p
	expired.ExpiresAt = time.Now().Add(-time.Second)
	if got, ok := From(authctx.With(context.Background(), expired)); ok || got.Subject != "" {
		t.Fatalf("From(expired) = (%+v, %v), want empty principal and false", got, ok)
	}
	if _, ok := From(authctx.With(context.Background(), Principal{})); ok {
		t.Fatal("From(zero expiry) ok = true, want false")
	}
}

func TestOperationValidationAndComparability(t *testing.T) {
	for _, name := range []string{"", " feed.read", "feed read", "feed\nread"} {
		if _, err := NewOperation(name); err == nil {
			t.Errorf("NewOperation(%q) error = nil, want invalid name", name)
		}
	}
	a, err := NewOperation("feed.post.read")
	if err != nil {
		t.Fatal(err)
	}
	b, err := NewOperation("feed.post.read")
	if err != nil {
		t.Fatal(err)
	}
	if a != b || a.Name() != "feed.post.read" || (Operation{}).Name() != "" {
		t.Fatalf("operations = (%q, %q), want equal named values and empty zero name", a.Name(), b.Name())
	}
}

func httpStatus(t *testing.T, err error) int {
	t.Helper()
	if err == nil {
		t.Fatal("error = nil, want status error")
	}
	statusErr := new(interface{ HTTPStatus() int })
	if !errors.As(err, statusErr) || *statusErr == nil {
		t.Fatalf("error %T does not expose HTTPStatus()", err)
	}
	return (*statusErr).HTTPStatus()
}

func livePrincipal(tenant string) Principal {
	return Principal{Subject: "user-alice", Tenant: tenant, ExpiresAt: time.Now().Add(time.Minute)}
}
