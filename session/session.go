//go:build !js || !wasm

// Package session adapts Werks server sessions to Wire's verified identity
// contract.
package session

import (
	"context"
	"errors"
	"net/http"
	"time"

	"github.com/monstercameron/GoWebFrameWerks/auth"
	"github.com/monstercameron/GoWebFrameWire/identity"
)

// PrincipalMapper derives a Wire principal from a Werks session that has
// already passed cookie, expiry, revocation and store verification.
type PrincipalMapper[U any] func(auth.Session[U]) (identity.Principal, error)

// Adapter authenticates one configured Werks session cookie for one audience.
// Its zero value is unavailable and must not be used. Adapter methods are safe
// for concurrent use when the supplied Werks codec and store are safe.
type Adapter[U any] struct {
	codec    *auth.CookieCodec[U]
	store    auth.SessionStore[U]
	cookie   string
	audience string
	mapUser  PrincipalMapper[U]
	now      func() time.Time
}

// New constructs a session adapter and binds store to codec so every Werks
// cookie verification checks live server-side state. Cookie name and audience
// are fixed at construction; neither is selected from request data.
func New[U any](codec *auth.CookieCodec[U], store auth.SessionStore[U], cookieName, audience string, mapper PrincipalMapper[U]) (*Adapter[U], error) {
	if codec == nil || store == nil || mapper == nil {
		return nil, errors.New("session codec, store and principal mapper are required")
	}
	if cookieName == "" || audience == "" {
		return nil, errors.New("session cookie name and audience are required")
	}
	codec.WithSessionStore(store)
	return &Adapter[U]{
		codec:    codec,
		store:    store,
		cookie:   cookieName,
		audience: audience,
		mapUser:  mapper,
		now:      time.Now,
	}, nil
}

// Authenticate verifies the configured Werks cookie and maps its user data to
// a principal. Invalid credentials return Unauthenticated; store failures and
// mapping failures return Unavailable. A mismatched audience is rejected.
func (a *Adapter[U]) Authenticate(ctx context.Context, credential identity.Credential, audience string) (identity.Principal, identity.Outcome) {
	if a == nil || a.codec == nil || a.store == nil || a.mapUser == nil || ctx == nil {
		return identity.Principal{}, identity.Unavailable()
	}
	if audience == "" || audience != a.audience {
		return identity.Principal{}, identity.Unauthenticated()
	}
	header := credential.Header()
	if len(header.Values("Authorization")) != 0 {
		return identity.Principal{}, identity.Unauthenticated()
	}
	cookies := header.Values("Cookie")
	if len(cookies) != 1 {
		return identity.Principal{}, identity.Unauthenticated()
	}
	req := (&http.Request{Header: header}).WithContext(ctx)
	if count := countCookies(req, a.cookie); count != 1 {
		return identity.Principal{}, identity.Unauthenticated()
	}
	sess, err := a.codec.VerifyRequest(req)
	if err != nil {
		if isStoreFailure(ctx, err) {
			return identity.Principal{}, identity.Unavailable()
		}
		return identity.Principal{}, identity.Unauthenticated()
	}
	now := a.now()
	if sess.ExpiresAt.IsZero() || !now.Before(sess.ExpiresAt) {
		return identity.Principal{}, identity.Unauthenticated()
	}
	p, err := a.mapUser(sess)
	if err != nil {
		return identity.Principal{}, identity.Unavailable()
	}
	if p.Subject == "" || p.ExpiresAt.IsZero() || !now.Before(p.ExpiresAt) || p.ExpiresAt.After(sess.ExpiresAt) {
		return identity.Principal{}, identity.Unauthenticated()
	}
	p.Audience = a.audience
	return p, identity.Allow()
}

// Issue persists a live session and writes its secure Werks cookie. The
// session must have an ID and an explicit future expiry no later than any
// application policy permits.
func (a *Adapter[U]) Issue(ctx context.Context, w http.ResponseWriter, sess auth.Session[U]) error {
	if a == nil || a.codec == nil || a.store == nil || ctx == nil || w == nil {
		return errors.New("session adapter, context and response writer are required")
	}
	if sess.ID == "" || sess.ExpiresAt.IsZero() || !a.now().Before(sess.ExpiresAt) {
		return errors.New("session ID and future expiry are required")
	}
	return a.codec.SetCookieContext(ctx, w, sess)
}

// Rotate verifies and revokes the presented session before issuing next. The
// Werks public API does not provide an atomic replace operation: if issuing
// next fails after revocation, the old session remains revoked. The caller
// should treat that result as a sign-out and start a fresh login.
func (a *Adapter[U]) Rotate(ctx context.Context, w http.ResponseWriter, r *http.Request, next auth.Session[U]) error {
	if a == nil || ctx == nil || w == nil || r == nil {
		return errors.New("session adapter, context, request and response writer are required")
	}
	if countCookies(r, a.cookie) != 1 {
		return errors.New("exactly one session cookie is required for rotation")
	}
	old, err := a.codec.VerifyRequest(r.WithContext(ctx))
	if err != nil {
		return err
	}
	if next.ID == "" || next.ID == old.ID || next.ExpiresAt.IsZero() || !a.now().Before(next.ExpiresAt) {
		return errors.New("rotation requires a new session ID and future expiry")
	}
	if err := a.codec.Revoke(ctx, old.ID); err != nil {
		return err
	}
	return a.Issue(ctx, w, next)
}

// SignOut revokes the session presented by r and expires its browser cookie.
// Repeated or ambiguous session cookies are rejected before Werks' logout
// method can select one of them.
func (a *Adapter[U]) SignOut(w http.ResponseWriter, r *http.Request) error {
	if a == nil || a.codec == nil || w == nil || r == nil {
		return errors.New("session adapter, request and response writer are required")
	}
	if countCookies(r, a.cookie) != 1 {
		return errors.New("exactly one session cookie is required for sign-out")
	}
	return a.codec.Logout(w, r)
}

func countCookies(r *http.Request, name string) int {
	if r == nil {
		return 0
	}
	n := 0
	for _, cookie := range r.Cookies() {
		if cookie.Name == name {
			n++
		}
	}
	return n
}

func isStoreFailure(ctx context.Context, err error) bool {
	if err == nil {
		return false
	}
	if ctx != nil && ctx.Err() != nil {
		return true
	}
	return !errors.Is(err, auth.ErrInvalidToken) &&
		!errors.Is(err, auth.ErrInvalidSignature) &&
		!errors.Is(err, auth.ErrSessionExpired) &&
		!errors.Is(err, auth.ErrSessionRevoked) &&
		!errors.Is(err, auth.ErrCookieTooLarge)
}
