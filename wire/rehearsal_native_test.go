//go:build !js || !wasm

package wire_test

import (
	"context"
	"io"
	"net/http"
	"net/http/cookiejar"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/monstercameron/GoWebFrameWerks/app"
	"github.com/monstercameron/GoWebFrameWerks/h"
	"github.com/monstercameron/GoWebFrameWerks/router"
	"github.com/monstercameron/GoWebFrameWire/identity"
	wire "github.com/monstercameron/GoWebFrameWire/wire"
)

type rehearsalAuthenticator struct {
	token string
	user  identity.Principal
}

func (a rehearsalAuthenticator) Authenticate(_ context.Context, credential identity.Credential, audience string) (identity.Principal, identity.Outcome) {
	for _, cookie := range credential.Header().Values("Cookie") {
		if cookie == "wire_session="+a.token && audience == a.user.Audience {
			return a.user, identity.Allow()
		}
	}
	return identity.Principal{}, identity.Unauthenticated()
}

func TestSingleProcessTwoWerksAppsHTTPIsolation(t *testing.T) {
	type record struct{ owner, body string }
	newApp := func(name, token, tenant string) (*wire.Server, *httptest.Server, map[string]record) {
		t.Helper()
		principal := identity.Principal{
			Subject: "user-" + name, ClientID: "browser", Tenant: tenant,
			Issuer: "fixture", Audience: "app-" + name, Scopes: []string{"records:write"},
			Revision: 1, ExpiresAt: time.Now().Add(time.Hour),
		}
		op := mustRehearsalOperation(t, name)
		server, err := wire.New(
			wire.WithAuthenticator(principal.Audience, rehearsalAuthenticator{token: token, user: principal}),
			wire.WithOperation(op, func(context.Context, identity.Principal) identity.Outcome { return identity.Allow() }),
		)
		if err != nil {
			t.Fatal(err)
		}
		records := make(map[string]record)
		var mu sync.Mutex
		mux := http.NewServeMux()
		mux.HandleFunc("POST /login", func(w http.ResponseWriter, _ *http.Request) {
			http.SetCookie(w, &http.Cookie{Name: "wire_session", Value: token, Path: "/", HttpOnly: true, SameSite: http.SameSiteLaxMode})
			w.WriteHeader(http.StatusNoContent)
		})
		protected, err := server.Protect(op, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if _, ok := identity.From(r.Context()); !ok {
				http.Error(w, "missing principal", http.StatusUnauthorized)
				return
			}
			id := strings.TrimPrefix(r.URL.Path, "/records/")
			mu.Lock()
			defer mu.Unlock()
			switch r.Method {
			case http.MethodPost:
				if _, exists := records[id]; exists {
					http.Error(w, "exists", http.StatusConflict)
					return
				}
				body, err := io.ReadAll(r.Body)
				if err != nil {
					http.Error(w, "invalid body", http.StatusBadRequest)
					return
				}
				records[id] = record{owner: tenant, body: string(body)}
				w.WriteHeader(http.StatusCreated)
			case http.MethodGet:
				item, ok := records[id]
				if !ok || item.owner != tenant {
					http.NotFound(w, r)
					return
				}
				_, _ = w.Write([]byte(item.body))
			case http.MethodPut:
				item, ok := records[id]
				if !ok || item.owner != tenant {
					http.NotFound(w, r)
					return
				}
				body, err := io.ReadAll(r.Body)
				if err != nil {
					http.Error(w, "invalid body", http.StatusBadRequest)
					return
				}
				item.body = string(body)
				records[id] = item
				w.WriteHeader(http.StatusNoContent)
			case http.MethodDelete:
				delete(records, id)
				w.WriteHeader(http.StatusNoContent)
			default:
				http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			}
		}))
		if err != nil {
			t.Fatal(err)
		}
		mux.Handle("/records/", protected)
		pages := router.New()
		pages.HandleIndex(func(context.Context, *router.Context) h.Node { return h.H1(h.T("public " + name)) })
		werkApp := app.New(pages)
		mux.Handle("/public/", http.StripPrefix("/public", werkApp.Handler()))
		handler := server.Wrap(mux)
		httpServer := httptest.NewServer(handler)
		t.Cleanup(func() {
			httpServer.Close()
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			if err := server.Shutdown(ctx); err != nil {
				t.Errorf("shutdown app %s: %v", name, err)
			}
		})
		return server, httpServer, records
	}

	_, first, firstRecords := newApp("first", "token-first", "tenant-first")
	_, second, secondRecords := newApp("second", "token-second", "tenant-second")
	firstJar, err := cookiejar.New(nil)
	if err != nil {
		t.Fatal(err)
	}
	firstClient := &http.Client{Jar: firstJar}
	secondClient := &http.Client{}
	request := func(client *http.Client, method, target, body string) (*http.Response, string) {
		t.Helper()
		req, err := http.NewRequest(method, target, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		if method != http.MethodGet {
			u := req.URL
			req.Header.Set("Origin", u.Scheme+"://"+u.Host)
		}
		resp, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		got, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatal(err)
		}
		return resp, string(got)
	}
	check := func(resp *http.Response, want int, label string) {
		t.Helper()
		if resp.StatusCode != want {
			t.Fatalf("%s status = %d, want %d", label, resp.StatusCode, want)
		}
	}

	resp, public := request(secondClient, http.MethodGet, second.URL+"/public/", "")
	check(resp, http.StatusOK, "anonymous public read")
	if !strings.Contains(public, "public second") {
		t.Fatalf("public body = %q, want second app content", public)
	}
	resp, _ = request(firstClient, http.MethodGet, first.URL+"/records/item-1", "")
	check(resp, http.StatusUnauthorized, "anonymous protected read")
	resp, _ = request(firstClient, http.MethodPost, first.URL+"/login", "")
	check(resp, http.StatusNoContent, "first app login")
	resp, _ = request(firstClient, http.MethodPost, first.URL+"/records/item-1", "created")
	check(resp, http.StatusCreated, "create")
	resp, got := request(firstClient, http.MethodGet, first.URL+"/records/item-1", "")
	check(resp, http.StatusOK, "read")
	if got != "created" {
		t.Fatalf("read body = %q, want created", got)
	}
	resp, _ = request(firstClient, http.MethodPut, first.URL+"/records/item-1", "updated")
	check(resp, http.StatusNoContent, "update")
	resp, got = request(firstClient, http.MethodGet, first.URL+"/records/item-1", "")
	check(resp, http.StatusOK, "read after update")
	if got != "updated" {
		t.Fatalf("updated body = %q, want updated", got)
	}
	resp, _ = request(firstClient, http.MethodGet, second.URL+"/records/item-1", "")
	check(resp, http.StatusUnauthorized, "first app cookie against second app")
	resp, _ = request(secondClient, http.MethodGet, second.URL+"/records/item-1", "")
	check(resp, http.StatusUnauthorized, "second app has no first app cookie")
	if len(secondRecords) != 0 || len(firstRecords) != 1 {
		t.Fatalf("isolated record counts = first:%d second:%d, want 1 and 0", len(firstRecords), len(secondRecords))
	}
	resp, _ = request(firstClient, http.MethodDelete, first.URL+"/records/item-1", "")
	check(resp, http.StatusNoContent, "delete")
	resp, _ = request(firstClient, http.MethodGet, first.URL+"/records/item-1", "")
	check(resp, http.StatusNotFound, "read after delete")
	if len(firstRecords) != 0 || len(secondRecords) != 0 {
		t.Fatalf("records after delete = first:%d second:%d, want both empty", len(firstRecords), len(secondRecords))
	}
}

func mustRehearsalOperation(t *testing.T, appName string) identity.Operation {
	t.Helper()
	op, err := identity.NewOperation("rehearsal." + appName + ".records")
	if err != nil {
		t.Fatal(err)
	}
	return op
}
