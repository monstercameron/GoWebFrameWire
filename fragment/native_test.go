//go:build !js || !wasm

package fragment

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/monstercameron/GoWebFrameWerks/app"
	"github.com/monstercameron/GoWebFrameWerks/css"
	"github.com/monstercameron/GoWebFrameWerks/h"
)

func TestHandlerNegotiatesFragmentAndHistoryRestore(t *testing.T) {
	fullCalls := 0
	viewCalls := 0
	document := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fullCalls++
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Header().Add("Vary", "Accept-Language")
		_, _ = w.Write([]byte("<!doctype html><html>full</html>"))
	})
	handler, err := New(&app.App{}, document, func(context.Context, *http.Request) (h.Node, error) {
		viewCalls++
		return h.P(h.T("fragment <safe>")), nil
	})
	if err != nil {
		t.Fatal(err)
	}

	tests := []struct {
		name      string
		method    string
		request   string
		history   string
		wantBody  string
		wantFull  int
		wantViews int
	}{
		{name: "plain GET", method: http.MethodGet, wantBody: "<!doctype html><html>full</html>", wantFull: 1},
		{name: "plain POST", method: http.MethodPost, wantBody: "<!doctype html><html>full</html>", wantFull: 1},
		{name: "enhanced fragment", method: http.MethodPost, request: "true", wantBody: "<p>fragment &lt;safe&gt;</p>", wantViews: 1},
		{name: "history restore is document", method: http.MethodGet, request: "true", history: "true", wantBody: "<!doctype html><html>full</html>", wantFull: 1},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			fullCalls, viewCalls = 0, 0
			req := httptest.NewRequest(tc.method, "/feed", nil)
			if tc.request != "" {
				req.Header.Set("HX-Request", tc.request)
			}
			if tc.history != "" {
				req.Header.Set("HX-History-Restore-Request", tc.history)
			}
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)
			if got := rec.Body.String(); got != tc.wantBody {
				t.Errorf("body got %q, want %q", got, tc.wantBody)
			}
			if fullCalls != tc.wantFull || viewCalls != tc.wantViews {
				t.Errorf("calls got document=%d view=%d, want document=%d view=%d", fullCalls, viewCalls, tc.wantFull, tc.wantViews)
			}
			if got := rec.Header().Get("Cache-Control"); got != "private, no-store" {
				t.Errorf("Cache-Control got %q, want private, no-store", got)
			}
			if got := rec.Header().Get("X-Content-Type-Options"); got != "nosniff" {
				t.Errorf("X-Content-Type-Options got %q, want nosniff", got)
			}
			varyHeaders := []string{"HX-Request", "HX-History-Restore-Request"}
			if tc.wantFull != 0 {
				varyHeaders = append(varyHeaders, "Accept-Language")
			}
			for _, vary := range varyHeaders {
				if !hasVary(rec.Header(), vary) {
					t.Errorf("Vary got %q, want %q", rec.Header().Values("Vary"), vary)
				}
			}
		})
	}
}

func TestHandlerAddsCollectedCSSPreload(t *testing.T) {
	var collected string
	handler, err := New(&app.App{}, http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}),
		func(context.Context, *http.Request) (h.Node, error) {
			return h.P(css.Style(css.Color("red")), h.T("styled")), nil
		},
		WithCSSURL(func(cssText string) (string, error) {
			collected = cssText
			return "/assets/fragment.css", nil
		}),
	)
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodGet, "/feed", nil)
	req.Header.Set("HX-Request", "true")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if collected == "" {
		t.Fatal("CSS resolver received empty CSS")
	}
	if got := rec.Header().Get("Link"); got != "</assets/fragment.css>; rel=preload; as=style" {
		t.Errorf("Link got %q, want stylesheet preload", got)
	}
	if got := rec.Header().Get("Content-Type"); got != "text/html; charset=utf-8" {
		t.Errorf("Content-Type got %q, want text/html; charset=utf-8", got)
	}
}

func TestNewRejectsMissingDependenciesAndUnsafeCSSURL(t *testing.T) {
	document := http.HandlerFunc(func(http.ResponseWriter, *http.Request) {})
	view := func(context.Context, *http.Request) (h.Node, error) { return h.P(), nil }
	for _, tc := range []struct {
		name string
		app  *app.App
		doc  http.Handler
		view View
	}{
		{name: "nil app", doc: document, view: view},
		{name: "nil document", app: &app.App{}, view: view},
		{name: "nil view", app: &app.App{}, doc: document},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := New(tc.app, tc.doc, tc.view); err == nil {
				t.Fatal("got nil error, want configuration error")
			}
		})
	}
	for _, value := range []string{"https://example.test/a.css", "//example.test/a.css", "/a.css\r\nX-Test: bad"} {
		if validCSSURL(value) {
			t.Errorf("validCSSURL(%q) got true, want false", value)
		}
	}
	if !validCSSURL("/assets/a.css") {
		t.Fatal("valid local CSS URL rejected")
	}
}

func hasVary(header http.Header, want string) bool {
	for _, line := range header.Values("Vary") {
		for _, name := range strings.Split(line, ",") {
			if strings.EqualFold(strings.TrimSpace(name), want) {
				return true
			}
		}
	}
	return false
}
