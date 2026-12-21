//go:build !js || !wasm

package fragmentprobe

import (
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/monstercameron/GoWebFrameWerks/app"
	"github.com/monstercameron/GoWebFrameWerks/h"
	"github.com/monstercameron/GoWebFrameWire/fragment"
	"github.com/monstercameron/GoWebFrameWire/htmlex"
	wire "github.com/monstercameron/GoWebFrameWire/wire"
)

func TestHTMLeXStreamThroughWireProxy(t *testing.T) {
	if os.Getenv("WIRE_FRAGMENTPROBE") != "1" {
		t.Skip("set WIRE_FRAGMENTPROBE=1 to run the real-browser integration proof")
	}

	htmlexRoot := os.Getenv("HTMLEX_ROOT")
	if htmlexRoot == "" {
		t.Fatal("HTMLEX_ROOT must name the local HTMLeX 1.3 checkout")
	}
	version, err := packageVersion(htmlexRoot)
	if err != nil {
		t.Fatal(err)
	}
	if version != "1.3.0" {
		t.Fatalf("HTMLeX version = %q, want 1.3.0", version)
	}

	ack := make(chan struct{})
	canceled := make(chan struct{})
	producerDone := make(chan struct{})
	releaseSuperseded := make(chan struct{})
	supersededDone := make(chan struct{})
	var supersedeCalls atomic.Int32
	var retryCalls atomic.Int32
	var retryEffects atomic.Int32
	var writes atomic.Int32
	upstreamMux := http.NewServeMux()
	upstreamMux.HandleFunc("POST /posts", func(w http.ResponseWriter, r *http.Request) {
		kind, err := fragment.Negotiate(w.Header(), r)
		if err != nil {
			http.Error(w, "conflicting representation marker", 400)
			return
		}
		r.Body = http.MaxBytesReader(w, r.Body, 8192)
		parseErr := r.ParseMultipartForm(8192)
		if parseErr != nil && parseErr != http.ErrNotMultipart || r.PostForm.Get("intent") != "publish" {
			http.Error(w, "expected multipart submission with intent", 400)
			return
		}
		body := r.PostForm.Get("body")
		if body == "" {
			part, err := htmlex.New("errors", htmlex.InnerHTML, h.Span(h.T("Enter a post")))
			if err == nil {
				part, err = part.WithStatus(422)
			}
			if err == nil {
				err = htmlex.WriteValidation(r.Context(), w, &app.App{}, part)
			}
			if err != nil {
				t.Error(err)
			}
			return
		}
		part, err := htmlex.New("posts", htmlex.Append, h.Li(h.T(body)))
		if err != nil {
			t.Error(err)
			return
		}
		writes.Add(1)
		if kind == fragment.Document {
			http.Redirect(w, r, "/fallback", http.StatusSeeOther)
			return
		}
		if err := htmlex.Write(r.Context(), w, &app.App{}, part); err != nil {
			t.Error(err)
		}
	})
	upstreamMux.HandleFunc("GET /fallback", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_, _ = io.WriteString(w, "<!doctype html><html><body><p>native fallback complete</p></body></html>")
	})
	upstreamMux.HandleFunc("GET /private", func(w http.ResponseWriter, r *http.Request) {
		user := "anonymous"
		if cookie, err := r.Cookie("user"); err == nil {
			user = cookie.Value
		}
		w.Header().Set("Cache-Control", "private, no-store")
		w.Header().Set("Vary", "Cookie")
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Header().Set("Emit", "profile:loaded")
		if strings.Contains(r.Header.Get("Accept-Encoding"), "gzip") {
			w.Header().Set("Content-Encoding", "gzip")
			zw := gzip.NewWriter(w)
			_, _ = fmt.Fprintf(zw, `<fragment target="#private(innerHTML)"><span>personalized %s</span></fragment>`, user)
			if err := zw.Close(); err != nil {
				t.Error(err)
			}
			return
		}
		_, _ = fmt.Fprintf(w, `<fragment target="#private(innerHTML)"><span>personalized %s</span></fragment>`, user)
	})
	acknowledge := sync.OnceFunc(func() { close(ack) })
	upstreamMux.HandleFunc("POST /ack", func(w http.ResponseWriter, _ *http.Request) {
		acknowledge()
		w.WriteHeader(http.StatusNoContent)
	})
	upstreamMux.HandleFunc("GET /stream", func(w http.ResponseWriter, r *http.Request) {
		defer close(producerDone)
		fragments := []string{"first", "second"}
		index := 0
		err := htmlex.Stream(r.Context(), w, &app.App{}, func(ctx context.Context) (htmlex.Fragment, error) {
			if index < len(fragments) {
				value := fragments[index]
				index++
				if index == 2 {
					timer := time.NewTimer(8 * time.Second)
					defer timer.Stop()
					select {
					case <-ack:
					case <-timer.C:
						return htmlex.Fragment{}, errors.New("browser did not acknowledge first fragment before timeout")
					case <-ctx.Done():
						return htmlex.Fragment{}, ctx.Err()
					}
				}
				return htmlex.New("feed", htmlex.Append, h.Div(h.T(value)))
			}
			<-ctx.Done()
			close(canceled)
			return htmlex.Fragment{}, ctx.Err()
		})
		if err != nil && !errors.Is(err, context.Canceled) {
			t.Errorf("HTMLeX Stream() error = %v", err)
		}
	})
	upstreamMux.HandleFunc("GET /chunks", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		flusher, ok := w.(http.Flusher)
		if !ok {
			t.Error("chunk fixture writer does not flush")
			return
		}
		for _, chunk := range []string{
			"<frag", `ment target="#chunks(append)"><span>one</span></frag`,
			`ment><fragment target="#chunks(append)"><span>two</span></frag`, "ment>",
		} {
			if _, err := io.WriteString(w, chunk); err != nil {
				return
			}
			flusher.Flush()
		}
	})
	upstreamMux.HandleFunc("GET /modes", func(w http.ResponseWriter, r *http.Request) {
		fragments := []struct {
			id       string
			strategy htmlex.Strategy
			text     string
		}{
			{"inner", htmlex.InnerHTML, "inner-new"},
			{"outer", htmlex.OuterHTML, "outer-new"},
			{"append", htmlex.Append, "append-new"},
			{"prepend", htmlex.Prepend, "prepend-new"},
			{"before-target", htmlex.Before, "before-new"},
			{"after-target", htmlex.After, "after-new"},
			{"remove", htmlex.Remove, ""},
		}
		parts := make([]htmlex.Fragment, 0, len(fragments))
		for _, item := range fragments {
			node := h.Div(h.T(item.text))
			if item.strategy == htmlex.OuterHTML {
				node = h.Div(h.ID(item.id), h.T(item.text))
			}
			part, err := htmlex.New(item.id, item.strategy, node)
			if err != nil {
				t.Error(err)
				return
			}
			parts = append(parts, part)
		}
		if err := htmlex.Write(r.Context(), w, &app.App{}, parts...); err != nil {
			t.Error(err)
		}
	})
	upstreamMux.HandleFunc("GET /alias", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("keep") != "yes" || r.URL.Query().Get("q") != "two words" {
			t.Errorf("aliased GET query = %q, want keep=yes and q=two words", r.URL.RawQuery)
			http.Error(w, "GET query values were not composed", http.StatusBadRequest)
			return
		}
		part, err := htmlex.New("alias-output", htmlex.Append, h.Div(h.T("query-ok")))
		if err != nil {
			t.Error(err)
			return
		}
		if err := htmlex.Write(r.Context(), w, &app.App{}, part); err != nil {
			t.Error(err)
		}
	})
	upstreamMux.HandleFunc("GET /scoped", func(w http.ResponseWriter, r *http.Request) {
		part, err := htmlex.New("scoped-target", htmlex.Append, h.Div(h.T("scoped-ok")))
		if err != nil {
			t.Error(err)
			return
		}
		if err := htmlex.Write(r.Context(), w, &app.App{}, part); err != nil {
			t.Error(err)
		}
	})
	upstreamMux.HandleFunc("GET /incomplete", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_, _ = io.WriteString(w, `<fragment target="#incomplete(append)"><span>must-not-appear</span>`)
	})
	upstreamMux.HandleFunc("POST /retry", func(w http.ResponseWriter, r *http.Request) {
		r.Body = http.MaxBytesReader(w, r.Body, 1024)
		parseErr := r.ParseMultipartForm(1024)
		if parseErr != nil && parseErr != http.ErrNotMultipart || r.PostForm.Get("operation") != "retry-op" {
			http.Error(w, "invalid retry operation", http.StatusBadRequest)
			return
		}
		attempt := retryCalls.Add(1)
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		if attempt == 1 {
			retryEffects.Add(1)
			_, _ = io.WriteString(w, `<fragment target="#retry(append)"><span>partial</span></fragment><fragment target="#retry(append)"><span>incomplete`)
			return
		}
		_, _ = io.WriteString(w, `<fragment target="#retry(append)"><span>second-attempt</span></fragment>`)
	})
	upstreamMux.HandleFunc("GET /supersede", func(w http.ResponseWriter, _ *http.Request) {
		attempt := supersedeCalls.Add(1)
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		if attempt > 1 {
			_, _ = io.WriteString(w, `<fragment target="#supersede(innerHTML)"><span>new</span></fragment>`)
			return
		}
		flusher, ok := w.(http.Flusher)
		if !ok {
			t.Error("supersede fixture writer does not flush")
			return
		}
		_, _ = io.WriteString(w, `<fragment target="#supersede(innerHTML)"><span>old-first</span></fragment>`)
		flusher.Flush()
		<-releaseSuperseded
		_, _ = io.WriteString(w, `<fragment target="#supersede(innerHTML)"><span>old-late</span></fragment>`)
		flusher.Flush()
		close(supersededDone)
	})
	upstreamMux.HandleFunc("POST /release-superseded", func(w http.ResponseWriter, _ *http.Request) {
		close(releaseSuperseded)
		<-supersededDone
		w.WriteHeader(http.StatusNoContent)
	})
	upstreamMux.HandleFunc("GET /counts", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if err := json.NewEncoder(w).Encode(map[string]int32{
			"retry": retryCalls.Load(), "retryEffects": retryEffects.Load(), "supersede": supersedeCalls.Load(),
		}); err != nil {
			t.Error(err)
		}
	})
	upstream := httptestServer(t, upstreamMux)
	upstreamURL, err := url.Parse(upstream.URL)
	if err != nil {
		t.Fatal(err)
	}
	proxy := httputil.NewSingleHostReverseProxy(upstreamURL)
	server, err := wire.New()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if err := server.Shutdown(ctx); err != nil {
			t.Errorf("Wire Shutdown() error = %v", err)
		}
	})

	assets := filepath.Join(htmlexRoot, "src", "public", "src")
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/assets/") {
			name := filepath.Base(r.URL.Path)
			if name != r.URL.Path[len("/assets/"):] || !strings.HasSuffix(name, ".js") {
				http.NotFound(w, r)
				return
			}
			body, err := os.ReadFile(filepath.Join(assets, name))
			if err != nil {
				http.NotFound(w, r)
				return
			}
			w.Header().Set("Content-Type", "text/javascript; charset=utf-8")
			if _, err := w.Write(body); err != nil {
				t.Error(err)
			}
			return
		}
		if r.URL.Path == "/" {
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			w.Header().Set("Content-Security-Policy", "default-src 'self'; object-src 'none'; base-uri 'none'")
			if _, err := io.WriteString(w, `<!doctype html><html lang="en"><head><meta charset="utf-8"><script type="module" src="/assets/main.js"></script></head><body>
<form method="post" action="/posts" post="/posts" request-marker validation="422">
<label>Post <input name="body"></label><button name="intent" value="publish">Publish</button>
</form><div id="errors" role="alert"></div><ul id="posts"></ul>
<button id="private-action" GET="/private" target="#private(innerHTML)">Private</button><div id="private"></div>
<button id="stream" GET="/stream" target="#feed(append)">stream</button><div id="feed"></div>
<button id="run-chunks" GET="/chunks" target="#chunks(append)">chunks</button><div id="chunks"></div>
<form method="get" action="/legacy-search" get="/alias?keep=yes" data-htmlex-target="#alias-output(append)"><label>Query <input name="q" value="two words"></label><button id="alias-action" type="submit">Search</button></form><div id="alias-output"></div>
<button id="run-modes" GET="/modes">modes</button>
<div id="inner">inner-old</div><div id="outer">outer-old</div><div id="append">append-old</div><div id="prepend">prepend-old</div>
<div id="before-target"></div><div id="after-target"></div><div id="remove">remove-old</div>
<button id="run-incomplete" GET="/incomplete" target="#incomplete(append)">incomplete</button><div id="incomplete"></div>
<form method="post" action="/retry" post="/retry" request-marker><input type="hidden" name="operation" value="retry-op"><button id="run-retry" type="submit">retry</button></form><div id="retry"></div>
<button id="run-supersede" GET="/supersede" target="#supersede(innerHTML)">supersede</button><div id="supersede"></div></body></html>`); err != nil {
				t.Error(err)
			}
			return
		}
		proxy.ServeHTTP(w, r)
	})
	front := httptestServer(t, server.Wrap(handler))

	node := os.Getenv("NODE")
	if node == "" {
		node = "node"
	}
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, node, "browser.mjs")
	cmd.Env = append(os.Environ(), "FRAGMENTPROBE_URL="+front.URL, "HTMLEX_ROOT="+htmlexRoot)
	output, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("browser proof failed: %v\n%s", err, output)
	}
	t.Logf("browser proof: %s", strings.TrimSpace(string(output)))
	if got := writes.Load(); got != 2 {
		t.Errorf("writes = %d, want one enhanced and one native valid submission", got)
	}

	select {
	case <-canceled:
	case <-time.After(5 * time.Second):
		t.Fatal("producer did not observe request cancellation after browser removed the action")
	}
	select {
	case <-producerDone:
	case <-time.After(3 * time.Second):
		t.Fatal("stream producer did not return after cancellation")
	}
}

func packageVersion(root string) (string, error) {
	data, err := os.ReadFile(filepath.Join(root, "package.json"))
	if err != nil {
		return "", fmt.Errorf("read HTMLeX package.json: %w", err)
	}
	var pkg struct{ Version string }
	if err := json.Unmarshal(data, &pkg); err != nil {
		return "", err
	}
	return pkg.Version, nil
}

func httptestServer(t *testing.T, handler http.Handler) *httptest.Server {
	t.Helper()
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	return server
}
