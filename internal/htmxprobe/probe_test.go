//go:build !js || !wasm

// Package htmxprobe exercises the pinned client through a real HTTP proxy.
package htmxprobe

import (
	"compress/gzip"
	"context"
	"crypto/sha256"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/monstercameron/GoWebFrameWerks/app"
	"github.com/monstercameron/GoWebFrameWerks/css"
	"github.com/monstercameron/GoWebFrameWerks/h"

	"github.com/monstercameron/GoWebFrameWire/fragment"
	"github.com/monstercameron/GoWebFrameWire/htmx"
	"github.com/monstercameron/GoWebFrameWire/wiretest"
)

const page = `<!doctype html><html lang="en"><head><title>Posts</title>
<meta name="htmx-config" content='{"allowEval":false,"allowScriptTags":false,"includeIndicatorStyles":false,"historyRestoreAsHxRequest":false,"responseHandling":[{"code":"204","swap":false},{"code":"422","swap":true},{"code":"[23]..","swap":true},{"code":"[45]..","swap":false,"error":true}]}'>
<script src="/htmx.js" defer></script><script src="/island.js" defer></script></head><body hx-history="false">
<a href="/next" hx-get="/next" hx-push-url="true" hx-target="body">Next</a>
<a href="/styled" hx-get="/styled" hx-target="#styled">Styled fragment</a><div id="styled"></div>
<form method="post" action="/posts" hx-post="/posts" hx-target="#posts" hx-swap="beforeend">
<label>Post <input name="body"></label><button name="intent" value="publish">Publish</button>
</form><div id="errors" role="alert"></div><ul id="posts"></ul><span id="count" role="status">0</span>
<div id="outside">outside survives</div><div id="owned"><probe-island></probe-island></div>
<button id="replace-owned" hx-get="/owned" hx-target="#owned" hx-swap="outerHTML">Replace owned subtree</button>
</body></html>`

func TestBrowser(t *testing.T) {
	file := os.Getenv("WIRE_HTMX_JS")
	if file == "" {
		t.Skip("set WIRE_HTMX_JS for the htmx 2.0.11 browser test")
	}
	js, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	if fmt.Sprintf("%x", sha256.Sum256(js)) != "d6fdc75f204e6bdefa99b69bf1e6d4ac69b8a364f77929f45c13476b4000f717" {
		t.Fatal("expected htmx.org@2.0.11 dist/htmx.min.js")
	}
	var writes atomic.Int32
	mux := http.NewServeMux()
	mux.HandleFunc("GET /htmx.js", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/javascript")
		if _, err := w.Write(js); err != nil {
			t.Error(err)
		}
	})
	mux.HandleFunc("GET /island.js", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/javascript")
		_, _ = io.WriteString(w, `customElements.define("probe-island", class extends HTMLElement {
  connectedCallback() { window.probeMounts = (window.probeMounts || 0) + 1; }
  disconnectedCallback() { window.probeDisposals = (window.probeDisposals || 0) + 1; }
});`)
	})
	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Security-Policy", "default-src 'self'; object-src 'none'; base-uri 'none'")
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		kind, err := fragment.Negotiate(w.Header(), r)
		if err != nil || kind != fragment.Document {
			http.Error(w, "expected full document", 400)
			return
		}
		if _, err := io.WriteString(w, page); err != nil {
			t.Error(err)
		}
	})
	mux.HandleFunc("GET /next", func(w http.ResponseWriter, r *http.Request) {
		if !htmx.IsRequest(r) {
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			_, _ = io.WriteString(w, "<!doctype html><html><body><p>Full page GET</p></body></html>")
			return
		}
		if err := htmx.Write(r.Context(), w, 200, h.P(h.T("Next page"))); err != nil {
			t.Error(err)
		}
	})
	mux.HandleFunc("GET /owned", func(w http.ResponseWriter, r *http.Request) {
		if !htmx.IsRequest(r) {
			http.Error(w, "expected htmx", 400)
			return
		}
		if err := htmx.Write(r.Context(), w, 200, h.Div(h.ID("owned"), h.T("replacement"))); err != nil {
			t.Error(err)
		}
	})
	styled, err := fragment.New(&app.App{}, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_, _ = io.WriteString(w, page)
	}), func(context.Context, *http.Request) (h.Node, error) {
		return h.Div(css.Style(css.Color("red")), h.T("styled fragment")), nil
	}, fragment.WithCSSURL(func(string) (string, error) { return "/assets/fragment.css", nil }))
	if err != nil {
		t.Fatal(err)
	}
	mux.Handle("GET /styled", styled)
	mux.HandleFunc("GET /assets/fragment.css", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/css; charset=utf-8")
		_, _ = io.WriteString(w, ".styled{color:red}")
	})
	mux.HandleFunc("GET /private", func(w http.ResponseWriter, r *http.Request) {
		user := "anonymous"
		if cookie, err := r.Cookie("user"); err == nil {
			user = cookie.Value
		}
		w.Header().Set("Cache-Control", "private, no-store")
		w.Header().Set("Vary", "Cookie")
		if htmx.IsRequest(r) {
			if err := htmx.Trigger(w.Header(), "profile:loaded"); err != nil {
				t.Error(err)
			}
		}
		if strings.Contains(r.Header.Get("Accept-Encoding"), "gzip") {
			w.Header().Set("Content-Encoding", "gzip")
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			zw := gzip.NewWriter(w)
			_, _ = fmt.Fprintf(zw, `<div id="private">personalized %s</div>`, user)
			if err := zw.Close(); err != nil {
				t.Error(err)
			}
			return
		}
		_, _ = fmt.Fprintf(w, `<div id="private">personalized %s</div>`, user)
	})
	mux.HandleFunc("POST /posts", func(w http.ResponseWriter, r *http.Request) {
		kind, err := fragment.Negotiate(w.Header(), r)
		if err != nil || kind == fragment.HTMLeX {
			http.Error(w, "unexpected marker", 400)
			return
		}
		r.Body = http.MaxBytesReader(w, r.Body, 4096)
		if err := r.ParseForm(); err != nil || r.PostForm.Get("intent") != "publish" {
			http.Error(w, "invalid submitter", 400)
			return
		}
		body := r.PostForm.Get("body")
		if body == "" {
			if kind == fragment.Document {
				w.Header().Set("Content-Type", "text/html; charset=utf-8")
				w.WriteHeader(http.StatusUnprocessableEntity)
				_, _ = io.WriteString(w, `<!doctype html><html><body><form method="post" action="/posts"><label>Post <input name="body"></label><button name="intent" value="publish">Publish</button></form><div role="alert">Enter a post</div></body></html>`)
				return
			}
			if err := htmx.Retarget(w.Header(), "errors", htmx.InnerHTML); err != nil {
				t.Error(err)
				return
			}
			if err := htmx.Write(r.Context(), w, 422, h.Span(h.T("Enter a post"))); err != nil {
				t.Error(err)
			}
			return
		}
		if body == "no swap" {
			w.WriteHeader(204)
			return
		}
		writes.Add(1)
		if kind == fragment.Document {
			http.Redirect(w, r, "/?posted=true", 303)
			return
		}
		oob, err := htmx.OutOfBand(htmx.OuterHTML)
		if err != nil {
			t.Error(err)
			return
		}
		node := h.Fragment(h.Li(h.T(body)), h.Span(h.ID("count"), h.Attr("role", "status"), oob, h.T("1")))
		if err := htmx.Write(r.Context(), w, 200, node); err != nil {
			t.Error(err)
		}
	})
	backend := httptest.NewServer(wiretest.New(t).Wrap(mux))
	defer backend.Close()
	target, err := url.Parse(backend.URL)
	if err != nil {
		t.Fatal(err)
	}
	front := httptest.NewServer(httputil.NewSingleHostReverseProxy(target))
	defer front.Close()
	compressedRequest, err := http.NewRequest(http.MethodGet, front.URL+"/private", nil)
	if err != nil {
		t.Fatal(err)
	}
	compressedRequest.Header.Set("Accept-Encoding", "gzip")
	compressedRequest.AddCookie(&http.Cookie{Name: "user", Value: "alice"})
	compressed, err := http.DefaultClient.Do(compressedRequest)
	if err != nil {
		t.Fatal(err)
	}
	defer compressed.Body.Close()
	if compressed.Header.Get("Content-Encoding") != "gzip" || compressed.Header.Get("Cache-Control") != "private, no-store" || !strings.Contains(strings.ToLower(compressed.Header.Get("Vary")), "cookie") {
		t.Fatalf("compressed private proxy headers = %v", compressed.Header)
	}
	reader, err := gzip.NewReader(compressed.Body)
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := io.ReadAll(reader)
	if err != nil {
		t.Fatal(err)
	}
	if err := reader.Close(); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(decoded), "personalized alice") {
		t.Fatalf("decoded proxy response = %q", decoded)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	output, err := exec.CommandContext(ctx, "node", "browser.cjs", front.URL).CombinedOutput()
	if err != nil {
		t.Fatalf("browser failed: %v\n%s", err, output)
	}
	t.Logf("%s", output)
	if got := writes.Load(); got != 2 {
		t.Fatalf("writes = %d, want one enhanced and one native", got)
	}
}
