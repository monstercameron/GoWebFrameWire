//go:build !js || !wasm

package fragmentprobe

import (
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
	wire "github.com/monstercameron/GoWebFrameWire"
	"github.com/monstercameron/GoWebFrameWire/fragment"
	"github.com/monstercameron/GoWebFrameWire/htmlex"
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
	var writes atomic.Int32
	upstreamMux := http.NewServeMux()
	upstreamMux.HandleFunc("POST /posts", func(w http.ResponseWriter, r *http.Request) {
		kind, err := fragment.Negotiate(w.Header(), r)
		if err != nil || kind != fragment.HTMLeX {
			http.Error(w, "expected HTMLeX marker", 400)
			return
		}
		r.Body = http.MaxBytesReader(w, r.Body, 8192)
		if err := r.ParseMultipartForm(8192); err != nil || r.PostForm.Get("intent") != "publish" {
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
		if err := htmlex.Write(r.Context(), w, &app.App{}, part); err != nil {
			t.Error(err)
		}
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
<button id="stream" GET="/stream" target="#feed(append)">stream</button><div id="feed"></div></body></html>`); err != nil {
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
	if got := writes.Load(); got != 1 {
		t.Errorf("writes = %d, want one valid submission", got)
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
