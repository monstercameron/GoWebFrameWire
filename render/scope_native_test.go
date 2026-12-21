//go:build !js || !wasm

package render

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/monstercameron/GoWebFrameWerks/app"
	"github.com/monstercameron/GoWebFrameWerks/h"
	"github.com/monstercameron/GoWebFrameWerks/router"
	"github.com/monstercameron/GoWebFrameWire/identity"
	"github.com/monstercameron/GoWebFrameWire/internal/authctx"
)

func TestWithPrivateScopeIsolatesWerksAppRenders(t *testing.T) {
	cache := app.NewComponentCache(16)
	mux := router.New()
	mux.Handle("/private", func(ctx context.Context, _ *router.Context) h.Node {
		principal, ok := identity.From(ctx)
		if !ok {
			return h.P(h.T("anonymous"))
		}
		return app.CacheComponent(ctx, "profile", func(context.Context) h.Node {
			return h.P(h.T(principal.Subject + "-profile"))
		})
	})
	serverApp := app.New(mux)

	makeContext := func(sessionID, subject string, revision uint64) context.Context {
		t.Helper()
		ctx := authctx.With(context.Background(), identity.Principal{
			Subject: subject, Tenant: "tenant-north", Issuer: "https://issuer.example",
			Scopes: []string{"feed:read", "SYN_BEARER_002"}, Revision: revision,
			ExpiresAt: time.Now().Add(time.Minute),
		})
		ctx = app.WithComponentCache(ctx, cache)
		ctx, err := WithPrivateScope(ctx, sessionID, "en-US", "build-a")
		if err != nil {
			t.Fatalf("WithPrivateScope() error = %v, want nil", err)
		}
		return ctx
	}

	render := func(ctx context.Context) string {
		t.Helper()
		result, err := serverApp.RenderToString(ctx, httptest.NewRequest(http.MethodGet, "/private", nil))
		if err != nil {
			t.Fatalf("RenderToString() error = %v, want nil", err)
		}
		return result.HTML
	}

	for _, tc := range []struct {
		name      string
		sessionID string
		subject   string
		revision  uint64
		want      string
	}{
		{name: "first user", sessionID: "SYN_COOKIE_001", subject: "user-alice", revision: 3, want: "user-alice-profile"},
		{name: "second user", sessionID: "SYN_COOKIE_002", subject: "user-bob", revision: 3, want: "user-bob-profile"},
		{name: "permission revision", sessionID: "SYN_COOKIE_001", subject: "user-alice", revision: 4, want: "user-alice-profile"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			html := render(makeContext(tc.sessionID, tc.subject, tc.revision))
			if !strings.Contains(html, tc.want) {
				t.Fatalf("rendered HTML missing %q", tc.want)
			}
			for _, marker := range []string{"SYN_COOKIE_001", "SYN_COOKIE_002", "SYN_BEARER_002"} {
				if strings.Contains(html, marker) {
					t.Errorf("rendered HTML leaked secret marker %q", marker)
				}
			}
		})
	}
}

func TestPrivateScopeIsolatesBufferedAndStreamedHTTPRenders(t *testing.T) {
	componentCache := app.NewComponentCache(8)
	mux := router.New()
	mux.Handle("/private", func(ctx context.Context, _ *router.Context) h.Node {
		principal, ok := identity.From(ctx)
		if !ok {
			return h.P(h.T("anonymous"))
		}
		build, _ := ctx.Value(renderBuildKey{}).(string)
		return app.CacheComponent(ctx, "profile", func(context.Context) h.Node {
			return h.P(h.T(principal.Subject + "-revision-" + strconv.FormatUint(principal.Revision, 10) + "-" + build))
		})
	})

	for _, mode := range []struct {
		name string
		mode app.SSRMode
	}{{name: "buffered", mode: app.SSRBuffered}, {name: "streamed", mode: app.SSRStream}} {
		t.Run(mode.name, func(t *testing.T) {
			page := app.New(mux).Handler(app.WithSSRMode(mode.mode))
			handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				principal, _ := identity.From(r.Context())
				build, _ := r.Context().Value(renderBuildKey{}).(string)
				ctx := app.WithComponentCache(r.Context(), componentCache)
				ctx = authctx.With(ctx, principal)
				ctx = context.WithValue(ctx, renderBuildKey{}, build)
				ctx, err := WithPrivateScope(ctx, "session-"+principal.Subject, "en-US", build)
				if err != nil {
					http.Error(w, "private scope unavailable", http.StatusInternalServerError)
					return
				}
				page.ServeHTTP(privateHeaderWriter{ResponseWriter: w}, r.WithContext(ctx))
			})

			cases := []struct {
				subject  string
				revision uint64
				build    string
			}{
				{subject: "user-alice", revision: 3, build: "build-a"},
				{subject: "user-bob", revision: 3, build: "build-a"},
				{subject: "user-alice", revision: 4, build: "build-a"},
				{subject: "user-alice", revision: 4, build: "build-b"},
				{subject: "user-alice", revision: 3, build: "build-a"},
			}
			for _, tc := range cases {
				subject, revision, build := tc.subject, tc.revision, tc.build
				principal := identity.Principal{
					Subject: subject, Tenant: "tenant-north", Issuer: "https://issuer.example",
					ClientID: "SYN_CLIENT_SECRET", GrantID: "SYN_GRANT_SECRET",
					Scopes: []string{"profile:read", "SYN_BEARER_SECRET"}, Revision: revision, ExpiresAt: time.Now().Add(time.Minute),
				}
				request := httptest.NewRequest(http.MethodGet, "/private", nil)
				request = request.WithContext(authctx.With(request.Context(), principal))
				request = request.WithContext(context.WithValue(request.Context(), renderBuildKey{}, build))
				response := httptest.NewRecorder()
				handler.ServeHTTP(response, request)
				if response.Code != http.StatusOK {
					t.Fatalf("subject %q got status %d body %q", subject, response.Code, response.Body.String())
				}
				want := subject + "-revision-" + strconv.FormatUint(revision, 10) + "-" + build
				if !strings.Contains(response.Body.String(), want) {
					t.Errorf("render lacks scoped profile %q: %q", want, response.Body.String())
				}
				for _, marker := range []string{"SYN_CLIENT_SECRET", "SYN_GRANT_SECRET", "SYN_BEARER_SECRET"} {
					if strings.Contains(response.Body.String(), marker) {
						t.Errorf("render leaked private marker %q: %q", marker, response.Body.String())
					}
				}
				if got := response.Header().Get("Cache-Control"); got != "private, no-store" {
					t.Errorf("Cache-Control = %q, want private, no-store", got)
				}
			}
		})
	}
}

type renderBuildKey struct{}

type privateHeaderWriter struct{ http.ResponseWriter }

func (w privateHeaderWriter) WriteHeader(status int) {
	SetPrivateHeaders(w.Header())
	w.ResponseWriter.WriteHeader(status)
}

func (w privateHeaderWriter) Write(body []byte) (int, error) {
	SetPrivateHeaders(w.Header())
	return w.ResponseWriter.Write(body)
}

func TestWithPrivateScopeSeparatesEveryRenderDimension(t *testing.T) {
	base := identity.Principal{
		Subject: "user-alice", Tenant: "tenant-north", Issuer: "issuer-a",
		Scopes: []string{"feed:read"}, Revision: 3, ExpiresAt: time.Now().Add(time.Minute),
	}
	makeScope := func(p identity.Principal, sessionID, locale, build string) (string, error) {
		ctx := authctx.With(context.Background(), p)
		ctx, err := WithPrivateScope(ctx, sessionID, locale, build)
		if err != nil {
			return "", err
		}
		scope, ok := app.CacheScopeFromContext(ctx)
		if !ok {
			return "", errors.New("cache scope missing")
		}
		return scope, nil
	}

	want, err := makeScope(base, "session-a", "en-US", "build-a")
	if err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		name string
		p    identity.Principal
		sid  string
		loc  string
		bld  string
	}{
		{name: "subject", p: func() identity.Principal { p := base; p.Subject = "user-bob"; return p }(), sid: "session-a", loc: "en-US", bld: "build-a"},
		{name: "tenant", p: func() identity.Principal { p := base; p.Tenant = "tenant-south"; return p }(), sid: "session-a", loc: "en-US", bld: "build-a"},
		{name: "issuer", p: func() identity.Principal { p := base; p.Issuer = "issuer-b"; return p }(), sid: "session-a", loc: "en-US", bld: "build-a"},
		{name: "revision", p: func() identity.Principal { p := base; p.Revision++; return p }(), sid: "session-a", loc: "en-US", bld: "build-a"},
		{name: "scope", p: func() identity.Principal { p := base; p.Scopes = []string{"feed:write"}; return p }(), sid: "session-a", loc: "en-US", bld: "build-a"},
		{name: "session", p: base, sid: "session-b", loc: "en-US", bld: "build-a"},
		{name: "locale", p: base, sid: "session-a", loc: "fr-FR", bld: "build-a"},
		{name: "build", p: base, sid: "session-a", loc: "en-US", bld: "build-b"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := makeScope(tc.p, tc.sid, tc.loc, tc.bld)
			if err != nil {
				t.Fatalf("makeScope() error = %v, want nil", err)
			}
			if got == want {
				t.Fatalf("scope for changed %s got the base scope", tc.name)
			}
		})
	}
	if strings.Contains(want, "session-a") || strings.Contains(want, "user-alice") {
		t.Fatalf("cache scope contains raw identity data: %q", want)
	}
}

func TestWithPrivateScopeRejectsIncompleteOrExpiredIdentity(t *testing.T) {
	valid := identity.Principal{
		Subject: "user-alice", Tenant: "tenant-north", Issuer: "issuer-a",
		Revision: 1, ExpiresAt: time.Now().Add(time.Minute),
	}
	cases := []struct {
		name string
		p    identity.Principal
		sid  string
		loc  string
		bld  string
	}{
		{name: "missing tenant", p: func() identity.Principal { p := valid; p.Tenant = ""; return p }(), sid: "session", loc: "en", bld: "build"},
		{name: "missing revision", p: func() identity.Principal { p := valid; p.Revision = 0; return p }(), sid: "session", loc: "en", bld: "build"},
		{name: "expired", p: func() identity.Principal { p := valid; p.ExpiresAt = time.Now().Add(-time.Second); return p }(), sid: "session", loc: "en", bld: "build"},
		{name: "missing session", p: valid, sid: "", loc: "en", bld: "build"},
		{name: "missing locale", p: valid, sid: "session", loc: "", bld: "build"},
		{name: "missing build", p: valid, sid: "session", loc: "en", bld: ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := authctx.With(context.Background(), tc.p)
			if _, err := WithPrivateScope(ctx, tc.sid, tc.loc, tc.bld); err == nil {
				t.Fatal("WithPrivateScope() error = nil, want an incomplete identity error")
			}
		})
	}
}

func TestSetPrivateHeaders(t *testing.T) {
	header := make(http.Header)
	header.Set("Cache-Control", "public, max-age=60")
	SetPrivateHeaders(header)
	if got := header.Get("Cache-Control"); got != "private, no-store" {
		t.Fatalf("Cache-Control got %q, want %q", got, "private, no-store")
	}
	SetPrivateHeaders(nil)
}
