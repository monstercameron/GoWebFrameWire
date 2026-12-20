//go:build !js || !wasm

package wire

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/monstercameron/GoWebFrameWire/boundary"
	"github.com/monstercameron/GoWebFrameWire/identity"
	"github.com/monstercameron/GoWebFrameWire/internal/authctx"
)

// Admission checks a named operation before its handler resolves resources.
type Admission func(context.Context, identity.Principal) identity.Outcome

// Delegator resolves a live grant for the verified user.
type Delegator interface {
	Delegate(ctx context.Context, user identity.Principal, grantID string) (identity.Principal, identity.Outcome)
}

type authConfig struct {
	limits     map[identity.Operation]limitConfig
	audience   string
	provider   identity.Authenticator
	delegator  Delegator
	operations map[identity.Operation]Admission
}

// WithAuthenticator binds the server to one trusted application audience.
func WithAuthenticator(appAudience string, provider identity.Authenticator) Option {
	return func(c *config) error {
		if provider == nil || appAudience == "" || strings.TrimSpace(appAudience) != appAudience || c.provider != nil {
			return errors.New("wire: expected one authenticator and a nonempty application audience")
		}
		c.provider, c.audience = provider, appAudience
		return nil
	}
}

// WithDelegator enables narrowing a verified identity to an independent grant.
func WithDelegator(provider Delegator) Option {
	return func(c *config) error {
		if provider == nil || c.delegator != nil {
			return errors.New("wire: invalid or duplicate delegator")
		}
		c.delegator = provider
		return nil
	}
}

// WithOperation declares the sole admission check for a standalone operation.
func WithOperation(op identity.Operation, check Admission) Option {
	return func(c *config) error {
		if op.Name() == "" || check == nil || c.operations[op] != nil {
			return errors.New("wire: invalid or duplicate operation")
		}
		if c.operations == nil {
			c.operations = make(map[identity.Operation]Admission)
		}
		c.operations[op] = check
		return nil
	}
}

type authenticationKey struct{}
type authentication struct {
	server  *Server
	failure error
	cookie  bool
}

func (s *Server) bind(ctx context.Context, p identity.Principal, failure error, cookie bool) context.Context {
	p.Scopes = slices.Clone(p.Scopes)
	ctx = authctx.With(ctx, p)
	return context.WithValue(ctx, authenticationKey{}, &authentication{s, failure, cookie})
}

func (s *Server) principal(ctx context.Context) (identity.Principal, error) {
	a, ok := ctx.Value(authenticationKey{}).(*authentication)
	if !ok || a.server != s {
		return identity.Principal{}, identity.Unauthenticated().Err()
	}
	if a.failure != nil {
		return identity.Principal{}, a.failure
	}
	p, ok := identity.From(ctx)
	if !ok {
		return identity.Principal{}, identity.Unauthenticated().Err()
	}
	return p, nil
}

func (s *Server) verified(ctx context.Context) bool {
	_, err := s.principal(ctx)
	return err == nil
}

// Authenticate returns a server-bound verified context for a service call.
// On failure it returns no context. Use Delegate to narrow a user's authority.
func (s *Server) Authenticate(ctx context.Context, credential identity.Credential, audience string) (context.Context, error) {
	if s == nil || s.cfg.provider == nil {
		return nil, identity.Unavailable().Err()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if audience != s.cfg.audience {
		return nil, identity.Unauthenticated().Err()
	}
	if prior, ok := authctx.From[identity.Principal](ctx); ok && prior.Delegated {
		return nil, identity.Deny("").Err()
	}
	headers := credential.Header()
	cookie := headers.Get("Cookie") != ""
	if !cookie && strings.TrimSpace(headers.Get("Authorization")) == "" {
		return nil, identity.Unauthenticated().Err()
	}
	p, result := s.cfg.provider.Authenticate(ctx, credential, audience)
	if err := result.Err(); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if p.Audience != audience || strings.TrimSpace(p.Subject) == "" || strings.TrimSpace(p.Issuer) == "" || !time.Now().Before(p.ExpiresAt) ||
		(p.Delegated && (p.ClientID == "" || p.GrantID == "")) {
		return nil, identity.Unauthenticated().Err()
	}
	return s.bind(ctx, p, nil, cookie), nil
}

func (s *Server) requestIdentity(ctx context.Context, header http.Header) context.Context {
	// An HTTP boundary must not inherit credentials from its parent request.
	ctx = s.bind(ctx, identity.Principal{}, identity.Unauthenticated().Err(), false)
	if s.cfg.provider == nil {
		return ctx
	}
	credential, err := identity.NewCredential(header)
	if err != nil {
		return ctx
	}
	verified, err := s.Authenticate(ctx, credential, s.cfg.audience)
	if err != nil {
		return s.bind(ctx, identity.Principal{}, err, false)
	}
	return verified
}

// Delegate verifies a grant and rejects changes in user, tenant or issuer,
// increases in scope, renewed lifetimes and repeated delegation.
func (s *Server) Delegate(ctx context.Context, grantID string) (context.Context, error) {
	if s == nil || s.cfg.delegator == nil {
		return nil, identity.Unavailable().Err()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	user, err := s.principal(ctx)
	if err != nil {
		return nil, err
	}
	if user.Delegated || strings.TrimSpace(grantID) == "" {
		return nil, identity.Deny("").Err()
	}
	input := user
	input.Scopes = slices.Clone(user.Scopes)
	child, outcome := s.cfg.delegator.Delegate(ctx, input, grantID)
	if err := outcome.Err(); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if child.Subject != user.Subject || child.Tenant != user.Tenant || child.Issuer != user.Issuer ||
		child.Audience != user.Audience || child.GrantID != grantID || strings.TrimSpace(child.ClientID) == "" ||
		(grantID == user.GrantID && user.ClientID != "" && child.ClientID != user.ClientID) ||
		child.ExpiresAt.After(user.ExpiresAt) || !time.Now().Before(child.ExpiresAt) {
		return nil, identity.Deny("").Err()
	}
	for _, scope := range child.Scopes {
		if !slices.Contains(user.Scopes, scope) {
			return nil, identity.Deny("").Err()
		}
	}
	child.Delegated = true
	a, _ := ctx.Value(authenticationKey{}).(*authentication)
	return s.bind(ctx, child, nil, a.cookie), nil
}

func (s *Server) admit(ctx context.Context, op identity.Operation) (context.Context, func(), error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	p, err := s.principal(ctx)
	if err != nil {
		return nil, nil, err
	}
	// A stream's setup budget covers policy and queueing. The admitted
	// subscription retains its parent cancellation and credential expiry.
	parent := ctx
	stream := s.cfg.procedures[op.Name()].stream
	if timeout := s.cfg.limits[op].timeout; stream && timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}
	outcome := s.cfg.operations[op](ctx, p)
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	if err := outcome.Err(); err != nil {
		return nil, nil, err
	}
	ctx, release, err := s.acquire(ctx, op)
	if err != nil {
		return nil, nil, err
	}
	if _, err := s.principal(ctx); err != nil {
		release()
		return nil, nil, err
	}
	if err := ctx.Err(); err != nil {
		release()
		return nil, nil, err
	}
	if stream {
		return parent, release, nil
	}
	return ctx, release, nil
}

// Protect checks a declared operation inside Wrap. Cookie-authenticated
// mutations require same-origin evidence before the first body read.
func (s *Server) Protect(op identity.Operation, next http.Handler) (http.Handler, error) {
	if s == nil || s.cfg.operations[op] == nil || next == nil {
		return nil, errors.New("wire: protected route needs a declared operation and handler")
	}
	admitted := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx, release, err := s.admit(r.Context(), op)
		if err != nil {
			s.writeError(w, r, err)
			return
		}
		defer release()
		auth, _ := ctx.Value(authenticationKey{}).(*authentication)
		route := &routeAdmission{op: op, auth: auth}
		defer route.used.Store(true)
		ctx = context.WithValue(ctx, admissionKey{}, route)
		next.ServeHTTP(w, r.WithContext(ctx))
	})
	protected := boundary.CookieProtection(admitted)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "private, no-store")
		a, _ := r.Context().Value(authenticationKey{}).(*authentication)
		if a != nil && a.server == s && a.cookie {
			protected.ServeHTTP(w, r)
			return
		}
		admitted.ServeHTTP(w, r)
	}), nil
}
