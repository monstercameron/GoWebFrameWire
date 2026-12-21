//go:build !js || !wasm

package session

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/monstercameron/GoWebFrameWerks/auth"
	"github.com/monstercameron/GoWebFrameWire/identity"
)

type user struct{ Subject string }

type failingStore struct{ auth.SessionStore[user] }

// sharedSessionStore models an application-owned store used by independent
// instances. Production deployments should replace it with a durable store.
type sharedSessionStore struct {
	mu      sync.Mutex
	entries map[string]auth.Session[user]
	fail    bool
}

// appLifecycleAuthority is a test-only model of app-owned durable challenge
// and refresh tables. Both instance handles share the same atomic authority.
type appLifecycleAuthority struct {
	mu         sync.Mutex
	challenges map[string]time.Time
	consumed   map[string]bool
	refresh    map[string]string
	used       map[string]string
	revoked    map[string]bool
}

type appLifecycleInstance struct{ authority *appLifecycleAuthority }

func newAppLifecycleAuthority() *appLifecycleAuthority {
	return &appLifecycleAuthority{
		challenges: make(map[string]time.Time), consumed: make(map[string]bool),
		refresh: make(map[string]string), used: make(map[string]string), revoked: make(map[string]bool),
	}
}

func (a appLifecycleInstance) issueChallenge(id string, expires time.Time) {
	a.authority.mu.Lock()
	defer a.authority.mu.Unlock()
	a.authority.challenges[id] = expires
}

func (a appLifecycleInstance) consumeChallenge(id string, now time.Time) bool {
	a.authority.mu.Lock()
	defer a.authority.mu.Unlock()
	expires, ok := a.authority.challenges[id]
	if !ok || a.authority.consumed[id] || !now.Before(expires) {
		return false
	}
	a.authority.consumed[id] = true
	return true
}

func (a appLifecycleInstance) issueRefresh(token, family string) {
	a.authority.mu.Lock()
	defer a.authority.mu.Unlock()
	a.authority.refresh[token] = family
}

func (a appLifecycleInstance) rotateRefresh(old, next string) bool {
	a.authority.mu.Lock()
	defer a.authority.mu.Unlock()
	family, ok := a.authority.refresh[old]
	if !ok {
		if priorFamily := a.authority.used[old]; priorFamily != "" {
			a.authority.revoked[priorFamily] = true
		}
		return false
	}
	if a.authority.revoked[family] {
		return false
	}
	delete(a.authority.refresh, old)
	a.authority.used[old] = family
	if next == "" {
		a.authority.revoked[family] = true
		return false
	}
	a.authority.refresh[next] = family
	return true
}

func (a appLifecycleInstance) familyActive(family string) bool {
	a.authority.mu.Lock()
	defer a.authority.mu.Unlock()
	return !a.authority.revoked[family]
}

func newSharedSessionStore() *sharedSessionStore {
	return &sharedSessionStore{entries: make(map[string]auth.Session[user])}
}

func (s *sharedSessionStore) Get(_ context.Context, id string) (auth.Session[user], bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.fail {
		return auth.Session[user]{}, false, errors.New("identity store unavailable")
	}
	value, ok := s.entries[id]
	return value, ok, nil
}

func (s *sharedSessionStore) Put(_ context.Context, value auth.Session[user]) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.fail {
		return errors.New("identity store unavailable")
	}
	s.entries[value.ID] = value
	return nil
}

func (s *sharedSessionStore) Delete(_ context.Context, id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.fail {
		return errors.New("identity store unavailable")
	}
	delete(s.entries, id)
	return nil
}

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

func TestIndependentInstancesShareSessionAuthority(t *testing.T) {
	oldKey := []byte(strings.Repeat("g", 32))
	newKey := []byte(strings.Repeat("h", 32))
	store := newSharedSessionStore()
	instanceA := newAdapter(t, oldKey, newKey, store)
	instanceB := newAdapter(t, newKey, oldKey, store)

	issued := httptest.NewRecorder()
	sess := sessionFor("shared-session")
	if err := instanceA.Issue(context.Background(), issued, sess); err != nil {
		t.Fatalf("instance A Issue: %v", err)
	}
	request := requestWithCookie(t, issued)
	credential, err := identity.NewCredential(request.Header)
	if err != nil {
		t.Fatal(err)
	}
	if _, outcome := instanceB.Authenticate(context.Background(), credential, "web-app"); outcome.Err() != nil {
		t.Fatalf("instance B verify during key overlap: %v", outcome.Err())
	}

	rotated := httptest.NewRecorder()
	if err := instanceB.Rotate(context.Background(), rotated, request, sessionFor("rotated-session")); err != nil {
		t.Fatalf("instance B Rotate: %v", err)
	}
	if _, outcome := instanceA.Authenticate(context.Background(), credential, "web-app"); outcome.Err() == nil {
		t.Fatal("instance A accepted revoked old session")
	}
	newCredential, err := identity.NewCredential(requestWithCookie(t, rotated).Header)
	if err != nil {
		t.Fatal(err)
	}
	if _, outcome := instanceA.Authenticate(context.Background(), newCredential, "web-app"); outcome.Err() != nil {
		t.Fatalf("instance A verify new session during rotation overlap: %v", outcome.Err())
	}

	store.mu.Lock()
	store.fail = true
	store.mu.Unlock()
	_, outcome := instanceA.Authenticate(context.Background(), newCredential, "web-app")
	if err := outcome.Err(); err == nil || err.(interface{ HTTPStatus() int }).HTTPStatus() != http.StatusServiceUnavailable {
		t.Fatalf("shared store outage outcome = %v, want 503", err)
	}
}

func TestIndependentInstancesConsumeChallengesAndRevokeRefreshFamily(t *testing.T) {
	authority := newAppLifecycleAuthority()
	instanceA := appLifecycleInstance{authority}
	instanceB := appLifecycleInstance{authority}
	now := time.Now()
	instanceA.issueChallenge("challenge-live", now.Add(time.Minute))
	instanceA.issueChallenge("challenge-expired", now.Add(-time.Second))
	if !instanceB.consumeChallenge("challenge-live", now) {
		t.Fatal("instance B failed to consume a live challenge issued on A")
	}
	if instanceA.consumeChallenge("challenge-live", now) {
		t.Fatal("instance A consumed a challenge already consumed on B")
	}
	if instanceB.consumeChallenge("challenge-expired", now) {
		t.Fatal("instance B consumed an expired challenge")
	}

	instanceA.issueRefresh("refresh-old", "family-1")
	if !instanceB.rotateRefresh("refresh-old", "refresh-next") {
		t.Fatal("instance B failed to rotate a refresh credential issued on A")
	}
	if !instanceA.familyActive("family-1") {
		t.Fatal("family revoked before replay")
	}
	if instanceA.rotateRefresh("refresh-old", "refresh-replay") {
		t.Fatal("instance A accepted a reused refresh credential")
	}
	if instanceB.familyActive("family-1") {
		t.Fatal("refresh replay did not revoke the grant family across instances")
	}
}
