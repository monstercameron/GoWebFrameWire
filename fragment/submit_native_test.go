//go:build !js || !wasm

package fragment_test

import (
	"context"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/monstercameron/GoWebFrameWerks/app"
	"github.com/monstercameron/GoWebFrameWerks/h"
	"github.com/monstercameron/GoWebFrameWerks/rpc"

	"github.com/monstercameron/GoWebFrameWire/fragment"
	"github.com/monstercameron/GoWebFrameWire/htmlex"
	"github.com/monstercameron/GoWebFrameWire/htmx"
	"github.com/monstercameron/GoWebFrameWire/identity"
	wire "github.com/monstercameron/GoWebFrameWire/wire"
	"github.com/monstercameron/GoWebFrameWire/wiretest"
)

type formSession struct{}

func (formSession) Authenticate(_ context.Context, cred identity.Credential, audience string) (identity.Principal, identity.Outcome) {
	cookie := cred.Header().Get("Cookie")
	if cookie != "sid=test" && cookie != "sid=other" && cookie != "sid=foreign" {
		return identity.Principal{}, identity.Unauthenticated()
	}
	subject := "author"
	if cookie == "sid=other" {
		subject = "other"
	}
	tenant := "tenant"
	if cookie == "sid=foreign" {
		tenant = "another-tenant"
	}
	return identity.Principal{Issuer: "fixture", Subject: subject, Tenant: tenant, Audience: audience, ExpiresAt: time.Now().Add(time.Hour)}, identity.Allow()
}

func TestOneProtectedActionAcrossFormVariants(t *testing.T) {
	type post struct{ Body, Intent string }
	contract := rpc.NewRegistry()
	action := rpc.Action[post, string](contract, "feed.publish")
	op, err := identity.NewOperation(action.Name())
	if err != nil {
		t.Fatal(err)
	}
	var checks, writes int
	server := wiretest.New(t, wire.WithRegistry(contract), wire.WithAuthenticator("feed", formSession{}),
		wire.WithProcedure(action, func(ctx context.Context, p post) (string, error) {
			user, ok := identity.From(ctx)
			if !ok || p.Intent != "publish" {
				t.Error("lost verified user or submitter")
			}
			writes++
			return user.Subject + ": " + p.Body, nil
		}, func(_ context.Context, p identity.Principal) identity.Outcome {
			checks++
			if p.Tenant != "tenant" {
				return identity.Deny("")
			}
			return identity.Allow()
		}))
	renderer := app.New(nil)
	t.Cleanup(func() {
		if err := renderer.Close(); err != nil {
			t.Error(err)
		}
	})
	route, err := server.Protect(op, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		variant, err := fragment.Negotiate(w.Header(), r)
		if err != nil {
			http.Error(w, "conflicting markers", 400)
			return
		}
		r.Body = http.MaxBytesReader(w, r.Body, 8192)
		if err := r.ParseMultipartForm(8192); err != nil && err != http.ErrNotMultipart {
			http.Error(w, "invalid input", 400)
			return
		}
		// The fixture session owns this token. Production forms use the session's random token.
		if r.PostForm.Get("csrf") != "fixture-token" {
			http.Error(w, "forbidden", 403)
			return
		}
		text, err := rpc.Invoke[post, string](r.Context(), server.Binding(), action, post{Body: r.PostForm.Get("body"), Intent: r.PostForm.Get("intent")})
		if err != nil {
			t.Error(err)
			return
		}
		row := h.Li(h.T(text))
		switch variant {
		case fragment.Document:
			http.Redirect(w, r, "/feed", http.StatusSeeOther)
		case fragment.HTMX:
			if err := htmx.Write(r.Context(), w, http.StatusOK, row); err != nil {
				t.Error(err)
			}
		case fragment.HTMLeX:
			part, err := htmlex.New("feed", htmlex.Append, row)
			if err != nil {
				t.Error(err)
				return
			}
			if err := htmlex.Write(r.Context(), w, renderer, part); err != nil {
				t.Error(err)
			}
		}
	}))
	if err != nil {
		t.Fatal(err)
	}
	handler := server.Wrap(route)
	for _, tc := range []struct {
		name            string
		hx, ex, history bool
		status          int
		want            string
		cookie          string
	}{
		{"document", false, false, false, 303, "", ""},
		{"htmx", true, false, false, 200, "<li>author: &lt;post&gt;</li>", ""},
		{"htmx other identity", true, false, false, 200, "<li>other: &lt;post&gt;</li>", "sid=other"},
		{"unauthorized action", true, false, false, 403, "", "sid=foreign"},
		{"htmlex", false, true, false, 200, `<fragment target="#feed(append)"><li>author: &lt;post&gt;</li></fragment>`, ""},
		{"restore", true, false, true, 303, "", ""},
		{"conflict", true, true, false, 400, "", ""},
		{"missing csrf", true, false, false, 403, "", ""},
		{"missing origin", false, true, false, 403, "", ""},
		{"missing session", false, true, false, 401, "", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			checks, writes = 0, 0
			fields := url.Values{"body": {"<post>"}, "intent": {"publish"}, "csrf": {"fixture-token"}}
			if tc.name == "missing csrf" {
				fields.Del("csrf")
			}
			data, media := fields.Encode(), "application/x-www-form-urlencoded"
			if tc.ex {
				var b strings.Builder
				mw := multipart.NewWriter(&b)
				for key := range fields {
					if err := mw.WriteField(key, fields.Get(key)); err != nil {
						t.Fatal(err)
					}
				}
				if err := mw.Close(); err != nil {
					t.Fatal(err)
				}
				data, media = b.String(), mw.FormDataContentType()
			}
			r := httptest.NewRequest("POST", "https://example.test/posts", strings.NewReader(data))
			r.Header.Set("Content-Type", media)
			if tc.name != "missing origin" {
				r.Header.Set("Origin", "https://example.test")
			}
			if tc.name != "missing session" {
				cookie := tc.cookie
				if cookie == "" {
					cookie = "sid=test"
				}
				r.Header.Set("Cookie", cookie)
			}
			if tc.hx {
				r.Header.Set("HX-Request", "true")
			}
			if tc.ex {
				r.Header.Set("HTMLeX-Request", "true")
			}
			if tc.history {
				r.Header.Set("HX-History-Restore-Request", "true")
			}
			rec := httptest.NewRecorder()
			rec.Header().Set("Vary", "Accept-Encoding")
			rec.Header().Set("ETag", `"document"`)
			handler.ServeHTTP(rec, r)
			if rec.Code != tc.status {
				t.Fatalf("got %d %q, want %d", rec.Code, rec.Body.String(), tc.status)
			}
			if tc.status >= 400 {
				if writes != 0 {
					t.Errorf("denied request wrote %d times", writes)
				}
				return
			}
			if writes != 1 || checks != 1 {
				t.Fatalf("got %d writes and %d checks, want one each", writes, checks)
			}
			if tc.status == 303 && rec.Header().Get("Location") != "/feed" {
				t.Error("missing native redirect")
			}
			if tc.status == 200 && rec.Body.String() != tc.want {
				t.Errorf("got %q, want %q", rec.Body.String(), tc.want)
			}
			vary := strings.ToLower(strings.Join(rec.Header().Values("Vary"), ","))
			for _, field := range []string{"accept-encoding", "hx-request", "hx-history-restore-request", "htmlex-request"} {
				if strings.Count(vary, field) != 1 {
					t.Errorf("Vary %q must include %s once", vary, field)
				}
			}
			if rec.Header().Get("ETag") != "" || rec.Header().Get("Cache-Control") != "private, no-store" {
				t.Error("document validator or cache policy leaked across variants")
			}
		})
	}
}
