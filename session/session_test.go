//go:build !js || !wasm

package session

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/monstercameron/GoWebFrameWerks/auth"
	"github.com/monstercameron/GoWebFrameWire/identity"
)

type user struct{ Subject string }

type failingStore struct{ auth.SessionStore[user] }

func (f failingStore) Get(context.Context, string) (auth.Session[user], bool, error) {
	return auth.Session[user]{}, false, errors.New("private store detail")
}

func newAdapter(t *testing.T, secret, previous []byte, store auth.SessionStore[user]) *Adapter[user] {
	t.Helper()
	cfg := auth.CookieConfig{Secret: secret}
	if previous != nil {
		cfg.PreviousSecrets = [][]byte{previous}
	}
	codec, err := auth.NewCookieCodec[user](cfg)
	if err != nil {
		t.Fatalf("NewCookieCodec: %v", err)
	}
	a, err := New(codec, store, "fw_session", "web-app", func(s auth.Session[user]) (identity.Principal, error) {
		return identity.Principal{Subject: s.User.Subject, ExpiresAt: s.ExpiresAt}, nil
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return a
}

func sessionFor(id string) auth.Session[user] {
	return auth.Session[user]{ID: id, User: user{Subject: "alice"}, ExpiresAt: time.Now().Add(time.Hour)}
}

func requestWithCookie(t *testing.T, w *httptest.ResponseRecorder) *http.Request {
	t.Helper()
	cookies := w.Result().Cookies()
	if len(cookies) != 1 {
		t.Fatalf("cookie count = %d, want 1", len(cookies))
	}
	r := httptest.NewRequest(http.MethodGet, "/", nil)
	r.AddCookie(cookies[0])
	return r
}

func TestAuthenticateIssueAudienceExpiryAndRedaction(t *testing.T) {
	store := auth.NewMemorySessionStore[user]()
	a := newAdapter(t, []byte(strings.Repeat("a", 32)), nil, store)
	recorder := httptest.NewRecorder()
	sess := sessionFor("session-1")
	if err := a.Issue(context.Background(), recorder, sess); err != nil {
		t.Fatalf("Issue: %v", err)
	}
	cookie := recorder.Result().Cookies()[0]
	if !cookie.Secure || !cookie.HttpOnly || cookie.SameSite != http.SameSiteLaxMode || cookie.Expires.IsZero() || cookie.MaxAge <= 0 {
		t.Fatalf("cookie flags or deadline = %+v, want secure HttpOnly SameSite and bounded expiry", cookie)
	}
	credential, err := identity.NewCredential(http.Header{"Cookie": {cookie.String()}})
	if err != nil {
		t.Fatalf("NewCredential: %v", err)
	}
	p, outcome := a.Authenticate(context.Background(), credential, "web-app")
	if err := outcome.Err(); err != nil {
		t.Fatalf("Authenticate error = %v, want nil", err)
	}
	if p.Subject != "alice" || p.Audience != "web-app" || !p.ExpiresAt.Equal(sess.ExpiresAt) {
		t.Fatalf("principal = %+v, want mapped verified session", p)
	}
	if _, outcome := a.Authenticate(context.Background(), credential, "other-app"); outcome.Err() == nil || outcome.Err().(interface{ HTTPStatus() int }).HTTPStatus() != http.StatusUnauthorized {
		t.Fatalf("audience mismatch outcome = %v, want 401", outcome.Err())
	}

	wrongName := &Adapter[user]{codec: a.codec, store: a.store, cookie: a.cookie, audience: a.audience, mapUser: a.mapUser, now: func() time.Time { return sess.ExpiresAt }}
	if _, outcome := wrongName.Authenticate(context.Background(), credential, "web-app"); outcome.Err() == nil || outcome.Err().(interface{ HTTPStatus() int }).HTTPStatus() != http.StatusUnauthorized {
		t.Fatalf("expired outcome = %v, want 401", outcome.Err())
	}
}

func TestAuthenticateRejectsDuplicateAndAmbiguousCredentials(t *testing.T) {
	store := auth.NewMemorySessionStore[user]()
	a := newAdapter(t, []byte(strings.Repeat("b", 32)), nil, store)
	recorder := httptest.NewRecorder()
	if err := a.Issue(context.Background(), recorder, sessionFor("s-duplicate")); err != nil {
		t.Fatalf("Issue: %v", err)
	}
	token := recorder.Result().Cookies()[0].String()
	for _, tc := range []struct {
		name string
		head http.Header
	}{
		{name: "duplicate session cookie", head: http.Header{"Cookie": {token + "; " + token}}},
		{name: "bearer and cookie", head: http.Header{"Cookie": {token}, "Authorization": {"Bearer hidden"}}},
		{name: "duplicate cookie headers", head: http.Header{"Cookie": {token, token}}},
		{name: "missing", head: make(http.Header)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cred, err := identity.NewCredential(tc.head)
			if err != nil {
				if tc.name != "duplicate cookie headers" && tc.name != "bearer and cookie" {
					t.Fatalf("NewCredential: %v", err)
				}
				return
			}
			_, outcome := a.Authenticate(context.Background(), cred, "web-app")
			if outcome.Err() == nil || outcome.Err().(interface{ HTTPStatus() int }).HTTPStatus() != http.StatusUnauthorized {
				t.Fatalf("outcome = %v, want 401", outcome.Err())
			}
		})
	}
}

func TestAuthenticateDistinguishesUnavailableStore(t *testing.T) {
	secret := []byte(strings.Repeat("c", 32))
	store := auth.NewMemorySessionStore[user]()
	issuer := newAdapter(t, secret, nil, store)
	issued := httptest.NewRecorder()
	if err := issuer.Issue(context.Background(), issued, sessionFor("s-store")); err != nil {
		t.Fatalf("Issue: %v", err)
	}
	cred, err := identity.NewCredential(http.Header{"Cookie": {issued.Result().Cookies()[0].String()}})
	if err != nil {
		t.Fatalf("NewCredential: %v", err)
	}
	a := newAdapter(t, secret, nil, failingStore{SessionStore: store})
	_, outcome := a.Authenticate(context.Background(), cred, "web-app")
	if outcome.Err() == nil || outcome.Err().(interface{ HTTPStatus() int }).HTTPStatus() != http.StatusServiceUnavailable || strings.Contains(outcome.Err().Error(), "private store detail") {
		t.Fatalf("store failure outcome = %v, want redacted 503", outcome.Err())
	}
}

func TestRotationSignOutAndPreviousKeyOverlap(t *testing.T) {
	oldKey := []byte(strings.Repeat("d", 32))
	newKey := []byte(strings.Repeat("e", 32))
	store := auth.NewMemorySessionStore[user]()
	oldIssuer := newAdapter(t, oldKey, nil, store)
	oldCookie := httptest.NewRecorder()
	old := sessionFor("s-old")
	if err := oldIssuer.Issue(context.Background(), oldCookie, old); err != nil {
		t.Fatalf("Issue old: %v", err)
	}
	rotator := newAdapter(t, newKey, oldKey, store)
	oldRequest := requestWithCookie(t, oldCookie)
	rotated := httptest.NewRecorder()
	if err := rotator.Rotate(context.Background(), rotated, oldRequest, sessionFor("s-new")); err != nil {
		t.Fatalf("Rotate: %v", err)
	}
	if _, ok, err := store.Get(context.Background(), old.ID); err != nil || ok {
		t.Fatalf("old session = (%v, %v), want revoked", ok, err)
	}
	if _, ok, err := store.Get(context.Background(), "s-new"); err != nil || !ok {
		t.Fatalf("new session = (%v, %v), want live", ok, err)
	}
	newReq := requestWithCookie(t, rotated)
	cred, err := identity.NewCredential(newReq.Header)
	if err != nil {
		t.Fatalf("NewCredential rotated: %v", err)
	}
	if _, outcome := rotator.Authenticate(context.Background(), cred, "web-app"); outcome.Err() != nil {
		t.Fatalf("Authenticate rotated session: %v", outcome.Err())
	}

	logout := httptest.NewRecorder()
	if err := rotator.SignOut(logout, newReq); err != nil {
		t.Fatalf("SignOut: %v", err)
	}
	cleared := logout.Result().Cookies()
	if len(cleared) != 1 || cleared[0].MaxAge != -1 || !cleared[0].Secure || !cleared[0].HttpOnly {
		t.Fatalf("cleared cookie = %+v, want secure expired cookie", cleared)
	}
	if _, ok, err := store.Get(context.Background(), "s-new"); err != nil || ok {
		t.Fatalf("signed-out session = (%v, %v), want revoked", ok, err)
	}
}

func TestSignOutRejectsDuplicateSessionCookie(t *testing.T) {
	a := newAdapter(t, []byte(strings.Repeat("f", 32)), nil, auth.NewMemorySessionStore[user]())
	r := httptest.NewRequest(http.MethodPost, "/logout", nil)
	r.Header.Set("Cookie", "fw_session=one; fw_session=two")
	if err := a.SignOut(httptest.NewRecorder(), r); err == nil {
		t.Fatal("SignOut error = nil, want duplicate-cookie rejection")
	}
}
