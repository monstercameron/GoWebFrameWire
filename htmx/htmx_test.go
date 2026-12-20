//go:build !js || !wasm

package htmx

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/monstercameron/GoWebFrameWerks/app"
	"github.com/monstercameron/GoWebFrameWerks/h"
)

func TestRequestHints(t *testing.T) {
	tests := []struct {
		name        string
		request     string
		restore     string
		wantHTMX    bool
		wantRestore bool
	}{
		{name: "ordinary", wantHTMX: false},
		{name: "htmx", request: "true", wantHTMX: true},
		{name: "case insensitive", request: " TRUE ", wantHTMX: true},
		{name: "restore overrides htmx", request: "true", restore: "true", wantRestore: true},
		{name: "restore alone", restore: "true", wantRestore: true},
		{name: "false is not true", request: "false"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			r := httptest.NewRequest(http.MethodGet, "/", nil)
			if tc.request != "" {
				r.Header.Set("HX-Request", tc.request)
			}
			if tc.restore != "" {
				r.Header.Set("HX-History-Restore-Request", tc.restore)
			}
			if got := IsRequest(r); got != tc.wantHTMX {
				t.Errorf("IsRequest() = %v, want %v", got, tc.wantHTMX)
			}
			if got := IsHistoryRestore(r); got != tc.wantRestore {
				t.Errorf("IsHistoryRestore() = %v, want %v", got, tc.wantRestore)
			}
		})
	}
}

func TestActionAttributesAndValidation(t *testing.T) {
	for _, tc := range []struct {
		method, path, wantMethod string
	}{
		{method: "get", path: "/posts?sort=new", wantMethod: `method="get"`},
		{method: "POST", path: "/posts", wantMethod: `method="post"`},
		{method: "delete", path: "/posts/7", wantMethod: `method="post"`},
	} {
		item, err := Action(tc.method, tc.path)
		if err != nil {
			t.Fatalf("Action(%q, %q): %v", tc.method, tc.path, err)
		}
		body := render(t, h.Div(item))
		if !strings.Contains(body, `hx-`+strings.ToLower(tc.method)+`="`+tc.path+`"`) || !strings.Contains(body, tc.wantMethod) || !strings.Contains(body, `action="`+tc.path+`"`) {
			t.Errorf("rendered action = %q", body)
		}
	}
	for _, tc := range []struct{ method, path string }{
		{method: "trace", path: "/posts"},
		{method: "post", path: "https://evil.test/posts"},
		{method: "post", path: "//evil.test/posts"},
		{method: "post", path: "/bad\\path"},
		{method: "post", path: "/bad\npath"},
	} {
		if _, err := Action(tc.method, tc.path); err == nil {
			t.Errorf("Action(%q, %q) error = nil, want error", tc.method, tc.path)
		}
	}
}

func TestTargetAndOutOfBand(t *testing.T) {
	attrs, err := Target("feed", BeforeEnd)
	if err != nil {
		t.Fatal(err)
	}
	body := render(t, h.Div(attrs...))
	if !strings.Contains(body, `hx-target="#feed"`) || !strings.Contains(body, `hx-swap="beforeend"`) {
		t.Fatalf("target attributes = %q", body)
	}
	oob, err := OutOfBand(OuterHTML)
	if err != nil {
		t.Fatal(err)
	}
	if got := render(t, h.Span(h.ID("count"), h.T("2"), oob)); !strings.Contains(got, `hx-swap-oob="outerHTML"`) {
		t.Fatalf("out-of-band element = %q", got)
	}
	if _, err := Target(`feed" hx-get="/steal`, InnerHTML); err == nil {
		t.Fatal("Target() error = nil for an unsafe selector ID")
	}
	if _, err := OutOfBand(Swap(0)); err == nil {
		t.Fatal("OutOfBand() error = nil for an invalid swap")
	}
}

func TestResponseHeaders(t *testing.T) {
	header := http.Header{"Vary": {"Accept-Encoding, HX-Request"}}
	if err := Retarget(header, "errors", InnerHTML); err != nil {
		t.Fatal(err)
	}
	if got := header.Get("HX-Retarget"); got != "#errors" {
		t.Errorf("HX-Retarget = %q, want %q", got, "#errors")
	}
	if got := header.Get("HX-Reswap"); got != "innerHTML" {
		t.Errorf("HX-Reswap = %q, want %q", got, "innerHTML")
	}
	if err := Trigger(header, "feed:changed"); err != nil {
		t.Fatal(err)
	}
	if got := header.Get("HX-Trigger"); got != "feed:changed" {
		t.Errorf("HX-Trigger = %q, want %q", got, "feed:changed")
	}
	if err := Redirect(header, "/feed?page=2"); err != nil {
		t.Fatal(err)
	}
	if got := header.Get("HX-Redirect"); got != "/feed?page=2" {
		t.Errorf("HX-Redirect = %q, want %q", got, "/feed?page=2")
	}
	for _, call := range []func() error{
		func() error { return Retarget(header, `x,body`, InnerHTML) },
		func() error { return Trigger(header, `change\r\nHX-Redirect:/evil`) },
		func() error { return Redirect(header, `//evil.test`) },
		func() error { return Redirect(header, `/feed#private`) },
	} {
		if err := call(); err == nil {
			t.Error("unsafe header value accepted")
		}
	}

	Vary(header)
	Vary(header)
	got := strings.Join(header.Values("Vary"), ",")
	if strings.Count(strings.ToLower(got), "hx-request") != 1 || !strings.Contains(strings.ToLower(got), "hx-history-restore-request") || !strings.Contains(got, "Accept-Encoding") {
		t.Errorf("Vary = %q, missing or duplicating tokens", got)
	}
}

func TestWriteStatusesAndSafeWerksRendering(t *testing.T) {
	node := h.Div(h.ID("errors"), h.T("<invalid>"))
	for _, tc := range []struct {
		name       string
		status     int
		wantStatus int
		wantBody   string
	}{
		{name: "validation", status: http.StatusUnprocessableEntity, wantStatus: http.StatusUnprocessableEntity, wantBody: `&lt;invalid&gt;`},
		{name: "no swap", status: http.StatusNoContent, wantStatus: http.StatusNoContent},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rec := httptest.NewRecorder()
			if err := Write(context.Background(), rec, tc.status, node); err != nil {
				t.Fatal(err)
			}
			res := rec.Result()
			defer res.Body.Close()
			if res.StatusCode != tc.wantStatus {
				t.Errorf("status = %d, want %d", res.StatusCode, tc.wantStatus)
			}
			if got := rec.Body.String(); !strings.Contains(got, tc.wantBody) {
				t.Errorf("body = %q, want substring %q", got, tc.wantBody)
			}
			if tc.status == http.StatusNoContent && rec.Body.Len() != 0 {
				t.Errorf("204 body = %q, want empty", rec.Body.String())
			}
			if got := res.Header.Get("X-Content-Type-Options"); got != "nosniff" {
				t.Errorf("X-Content-Type-Options = %q, want nosniff", got)
			}
			if got := res.Header.Get("Cache-Control"); got != "private, no-store" {
				t.Errorf("Cache-Control = %q, want private, no-store", got)
			}
			if tc.status != http.StatusNoContent && res.Header.Get("Content-Type") != "text/html; charset=utf-8" {
				t.Errorf("Content-Type = %q", res.Header.Get("Content-Type"))
			}
			vary := strings.ToLower(strings.Join(res.Header.Values("Vary"), ","))
			if !strings.Contains(vary, "hx-request") || !strings.Contains(vary, "hx-history-restore-request") {
				t.Errorf("Vary = %q, want htmx representation headers", vary)
			}
		})
	}
}

func render(t *testing.T, node h.Node) string {
	t.Helper()
	result, err := (&app.App{}).RenderFragment(context.Background(), node)
	if err != nil {
		t.Fatal(err)
	}
	return result.HTML
}
