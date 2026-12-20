// Package identity defines provider-neutral credentials and authorization
// contracts for Wire applications.
package identity

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/monstercameron/GoWebFrameWire/internal/authctx"

	"github.com/monstercameron/GoWebFrameWerks/fwerr"
)

type outcomeKind uint8

const (
	outcomeInvalid outcomeKind = iota
	outcomeAllow
	outcomeDeny
	outcomeUnavailable
	outcomeUnauthenticated
)

// Principal is the verified identity and authorization scope for one caller.
// Scopes returned by From are copied so callers cannot mutate stored context.
type Principal struct {
	Subject   string
	ClientID  string
	Tenant    string
	Issuer    string
	Scopes    []string
	Audience  string
	GrantID   string
	Revision  uint64
	Delegated bool
	ExpiresAt time.Time
}

// Resource pairs an authoritative tenant with a typed resource value.
type Resource[T any] struct {
	Tenant string
	Value  T
}

// Outcome is an explicit authentication or authorization result. Its zero
// value is invalid and fails closed as unavailable.
type Outcome struct {
	kind outcomeKind
	code fwerr.Code
}

// Allow returns an explicit successful outcome.
func Allow() Outcome { return Outcome{kind: outcomeAllow} }

// Deny returns an explicit authorization denial with a Werks error code.
func Deny(code fwerr.Code) Outcome { return Outcome{kind: outcomeDeny, code: code} }

// Unavailable returns an outcome for a failed or unavailable provider.
func Unavailable() Outcome { return Outcome{kind: outcomeUnavailable} }

// Unauthenticated returns an outcome for missing or invalid credentials.
func Unauthenticated() Outcome { return Outcome{kind: outcomeUnauthenticated} }

// Err returns nil only for Allow. Denials have HTTP status 403,
// unauthenticated outcomes have 401, and invalid or unavailable outcomes have
// 503. Error messages omit provider details and credential material.
func (o Outcome) Err() error {
	switch o.kind {
	case outcomeAllow:
		return nil
	case outcomeDeny:
		return outcomeError{status: http.StatusForbidden, err: fwerr.New(o.code, "access denied", nil)}
	case outcomeUnauthenticated:
		return outcomeError{status: http.StatusUnauthorized, err: errors.New("authentication required")}
	default:
		return outcomeError{status: http.StatusServiceUnavailable, err: errors.New("authorization unavailable")}
	}
}

type outcomeError struct {
	status int
	err    error
}

func (e outcomeError) Error() string   { return e.err.Error() }
func (e outcomeError) Unwrap() error   { return e.err }
func (e outcomeError) HTTPStatus() int { return e.status }

// Credential contains only copied Cookie and Authorization request headers.
// Its zero value contains no credentials.
type Credential struct {
	header http.Header
}

// NewCredential copies the supported credential headers and rejects duplicate
// values, case-ambiguous keys, and simultaneous cookie and bearer credentials.
func NewCredential(header http.Header) (Credential, error) {
	var out http.Header
	var cookie, authorization []string
	for key, values := range header {
		switch {
		case strings.EqualFold(key, "Cookie"):
			cookie = append(cookie, values...)
		case strings.EqualFold(key, "Authorization"):
			authorization = append(authorization, values...)
		}
	}
	if len(cookie) > 1 || len(authorization) > 1 || len(cookie) != 0 && len(authorization) != 0 {
		return Credential{}, errors.New("ambiguous credentials")
	}
	if len(cookie) == 0 && len(authorization) == 0 {
		return Credential{header: make(http.Header)}, nil
	}
	out = make(http.Header, 1)
	if len(cookie) == 1 {
		out.Set("Cookie", cookie[0])
	}
	if len(authorization) == 1 {
		out.Set("Authorization", authorization[0])
	}
	return Credential{header: out}, nil
}

// Header returns a defensive copy of the credential headers.
func (c Credential) Header() http.Header {
	out := make(http.Header, len(c.header))
	for key, values := range c.header {
		out[key] = append([]string(nil), values...)
	}
	return out
}

// String redacts credential values from formatted output.
func (Credential) String() string { return "[redacted]" }

// GoString redacts credential values from Go-syntax formatted output.
func (Credential) GoString() string { return "identity.Credential{[redacted]}" }

// Authenticator verifies a credential for the exact configured audience.
type Authenticator interface {
	Authenticate(ctx context.Context, credential Credential, audience string) (Principal, Outcome)
}

// Operation is a comparable, server-declared operation identity. Its zero
// value is invalid.
type Operation struct {
	name string
}

// NewOperation declares a stable operation name for a route, job or method.
func NewOperation(name string) (Operation, error) {
	if name == "" || strings.TrimSpace(name) != name {
		return Operation{}, errors.New("operation name must be non-empty and trimmed")
	}
	for _, r := range name {
		if r < 0x21 || r == 0x7f {
			return Operation{}, errors.New("operation name contains a control or whitespace character")
		}
	}
	return Operation{name: name}, nil
}

// Name returns the declared operation name, or an empty string for zero.
func (o Operation) Name() string { return o.name }

// Authorizer decides whether p may use op on the typed resource.
type Authorizer[T any] interface {
	Authorize(ctx context.Context, p Principal, op Operation, resource Resource[T]) Outcome
}

// From returns a live verified principal. The returned scope slice is
// independent of the slice held in context.
func From(ctx context.Context) (Principal, bool) {
	if ctx == nil {
		return Principal{}, false
	}
	p, ok := authctx.From[Principal](ctx)
	if !ok || p.ExpiresAt.IsZero() || !time.Now().Before(p.ExpiresAt) {
		return Principal{}, false
	}
	p.Scopes = append([]string(nil), p.Scopes...)
	return p, true
}

// Require checks identity and tenant before asking the typed resource policy.
// Only an explicit allow returns nil; zero outcomes and missing policy fail
// closed with 503.
func Require[T any](ctx context.Context, op Operation, resource Resource[T], authorizer Authorizer[T]) error {
	p, ok := From(ctx)
	if !ok {
		return Unauthenticated().Err()
	}
	if op.name == "" || resource.Tenant == "" || p.Tenant == "" || p.Tenant != resource.Tenant {
		return outcomeError{status: http.StatusForbidden, err: errors.New("access denied")}
	}
	if authorizer == nil {
		return Unavailable().Err()
	}
	return authorizer.Authorize(ctx, p, op, resource).Err()
}
