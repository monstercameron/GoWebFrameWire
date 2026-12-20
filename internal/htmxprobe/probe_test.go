//go:build !js || !wasm

// Package htmxprobe exercises the pinned client through a real HTTP proxy.
package htmxprobe

import (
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
	"sync/atomic"
	"testing"
	"time"

	"github.com/monstercameron/GoWebFrameWerks/h"

	"github.com/monstercameron/GoWebFrameWire/fragment"
	"github.com/monstercameron/GoWebFrameWire/htmx"
	"github.com/monstercameron/GoWebFrameWire/wiretest"
)

const page = `<!doctype html><html lang="en"><head><title>Posts</title>
<meta name="htmx-config" content='{"allowEval":false,"allowScriptTags":false,"includeIndicatorStyles":false,"historyRestoreAsHxRequest":false,"responseHandling":[{"code":"204","swap":false},{"code":"422","swap":true},{"code":"[23]..","swap":true},{"code":"[45]..","swap":false,"error":true}]}'>
<script src="/htmx.js" defer></script></head><body hx-history="false">
<a href="/next" hx-get="/next" hx-push-url="true" hx-target="body">Next</a>
<form method="post" action="/posts" hx-post="/posts" hx-target="#posts" hx-swap="beforeend">
<label>Post <input name="body"></label><button name="intent" value="publish">Publish</button>
</form><div id="errors" role="alert"></div><ul id="posts"></ul><span id="count" role="status">0</span>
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
			http.Error(w, "expected htmx", 400)
			return
		}
		if err := htmx.Write(r.Context(), w, 200, h.P(h.T("Next page"))); err != nil {
			t.Error(err)
		}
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
