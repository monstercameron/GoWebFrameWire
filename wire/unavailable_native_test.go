//go:build !js || !wasm

package wire_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	wire "github.com/monstercameron/GoWebFrameWire/wire"
)

// refusing returns a server that has withdrawn admission. A cancelled context
// stops admission at once, even with a drain delay configured.
func refusing(t *testing.T, opts ...wire.Option) *wire.Server {
	t.Helper()
	s, err := wire.New(opts...)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_ = s.BeginDrain(ctx)
	return s
}

func TestNewRejectsInvalidRefusalOptions(t *testing.T) {
	for _, tc := range []struct {
		name string
		opt  wire.Option
	}{
		{name: "zero retry after", opt: wire.WithRetryAfter(0)},
		{name: "negative retry after", opt: wire.WithRetryAfter(-time.Second)},
		{name: "nil unavailable handler", opt: wire.WithUnavailable(nil)},
		{name: "nil panic handler", opt: wire.WithPanicHandler(nil)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server, err := wire.New(tc.opt)
			if err == nil {
				t.Fatal("New error = nil, want validation error")
			}
			if server != nil {
				t.Fatalf("New server = %v, want nil", server)
			}
		})
	}
}

func TestRetryAfterIsWholeSecondsRoundedUpWithDrainDelayDefault(t *testing.T) {
	for _, tc := range []struct {
		name string
		opts []wire.Option
		want string
	}{
		{name: "no delay and no retry defaults to one", want: "1"},
		{name: "default is drain delay rounded up", opts: []wire.Option{wire.WithDrainDelay(2500 * time.Millisecond)}, want: "3"},
		{name: "whole seconds unchanged", opts: []wire.Option{wire.WithDrainDelay(5 * time.Second)}, want: "5"},
		{name: "explicit retry wins over delay", opts: []wire.Option{wire.WithDrainDelay(5 * time.Second), wire.WithRetryAfter(time.Second)}, want: "1"},
		{name: "fraction rounds up", opts: []wire.Option{wire.WithRetryAfter(1500 * time.Millisecond)}, want: "2"},
		{name: "sub-second minimum is one", opts: []wire.Option{wire.WithRetryAfter(time.Nanosecond)}, want: "1"},
		{name: "large value", opts: []wire.Option{wire.WithRetryAfter(time.Hour + time.Millisecond)}, want: "3601"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := refusing(t, tc.opts...)
			rec := httptest.NewRecorder()
			server.Wrap(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
				t.Error("draining server called handler")
			})).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
			if got := rec.Header().Get("Retry-After"); got != tc.want {
				t.Fatalf("Retry-After = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestZeroValueRefusalStillCarriesRetryAfter(t *testing.T) {
	var zero wire.Server
	rec := httptest.NewRecorder()
	zero.Wrap(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {})).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503", rec.Code)
	}
	if got := rec.Header().Get("Retry-After"); got != "1" {
		t.Fatalf("Retry-After = %q, want 1", got)
	}
	if got := rec.Header().Get("Cache-Control"); got != "no-store" {
		t.Fatalf("Cache-Control = %q, want no-store", got)
	}
}

func TestRefusalHeadersDependOnProtocol(t *testing.T) {
	server := refusing(t, wire.WithRetryAfter(7*time.Second))
	handler := server.Wrap(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	for _, tc := range []struct {
		name      string
		major     int
		wantClose bool
	}{
		{name: "HTTP/1.1", major: 1, wantClose: true},
		{name: "HTTP/2", major: 2, wantClose: false},
		{name: "HTTP/3", major: 3, wantClose: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, "/", nil)
			req.ProtoMajor = tc.major
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)
			if rec.Code != http.StatusServiceUnavailable {
				t.Fatalf("status = %d, want 503", rec.Code)
			}
			if got := rec.Header().Get("Retry-After"); got != "7" {
				t.Errorf("Retry-After = %q, want 7", got)
			}
			if got := rec.Header().Get("Cache-Control"); got != "no-store" {
				t.Errorf("Cache-Control = %q, want no-store", got)
			}
			got, present := rec.Header()["Connection"]
			if tc.wantClose && (!present || len(got) != 1 || got[0] != "close") {
				t.Errorf("Connection = %q, want close", got)
			}
			if !tc.wantClose && present {
				t.Errorf("Connection = %q, want no connection header on HTTP/%d", got, tc.major)
			}
		})
	}
}

func TestRefusalOverRealHTTP1AndHTTP2(t *testing.T) {
	server := refusing(t, wire.WithRetryAfter(4*time.Second))
	handler := server.Wrap(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		t.Error("draining server called handler")
	}))

	h1 := httptest.NewServer(handler)
	t.Cleanup(h1.Close)
	resp, err := h1.Client().Get(h1.URL + "/")
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.ProtoMajor != 1 {
		t.Fatalf("protocol = %s, want HTTP/1.x", resp.Proto)
	}
	if resp.StatusCode != http.StatusServiceUnavailable || resp.Header.Get("Retry-After") != "4" || resp.Header.Get("Cache-Control") != "no-store" {
		t.Fatalf("HTTP/1.1 refusal = %d headers %v, want 503 with Retry-After 4 and no-store", resp.StatusCode, resp.Header)
	}
	if !resp.Close {
		t.Fatal("HTTP/1.1 refusal did not close the connection")
	}

	h2 := httptest.NewUnstartedServer(handler)
	h2.EnableHTTP2 = true
	h2.StartTLS()
	t.Cleanup(h2.Close)
	resp, err = h2.Client().Get(h2.URL + "/")
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.ProtoMajor != 2 {
		t.Fatalf("protocol = %s, want HTTP/2", resp.Proto)
	}
	if resp.StatusCode != http.StatusServiceUnavailable || resp.Header.Get("Retry-After") != "4" || resp.Header.Get("Cache-Control") != "no-store" {
		t.Fatalf("HTTP/2 refusal = %d headers %v, want 503 with Retry-After 4 and no-store", resp.StatusCode, resp.Header)
	}
	if resp.Header.Get("Connection") != "" {
		t.Fatalf("HTTP/2 refusal has Connection header %q", resp.Header.Get("Connection"))
	}
}

func TestRefusalAnswersHEADWithoutBodyOverHTTP1(t *testing.T) {
	server := refusing(t, wire.WithRetryAfter(2*time.Second))
	srv := httptest.NewServer(server.Wrap(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {})))
	t.Cleanup(srv.Close)
	resp, err := srv.Client().Head(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable || resp.Header.Get("Retry-After") != "2" {
		t.Fatalf("HEAD refusal = %d, Retry-After %q; want 503 and 2", resp.StatusCode, resp.Header.Get("Retry-After"))
	}
}

func TestCustomUnavailablePageSetsHeadersAndForces503(t *testing.T) {
	for _, tc := range []struct {
		name  string
		page  func(w http.ResponseWriter, r *http.Request)
		want  int
		body  string
		check func(t *testing.T, w http.ResponseWriter)
	}{
		{
			name: "writes without status",
			page: func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, "branded") },
			want: http.StatusServiceUnavailable, body: "branded",
		},
		{
			name: "explicit 200 becomes 503",
			page: func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(http.StatusOK)
				_, _ = io.WriteString(w, "ok")
			},
			want: http.StatusServiceUnavailable, body: "ok",
		},
		{
			name: "explicit 404 becomes 503",
			page: func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNotFound) },
			want: http.StatusServiceUnavailable,
		},
		{
			name: "writes nothing",
			page: func(http.ResponseWriter, *http.Request) {},
			want: http.StatusServiceUnavailable,
		},
		{
			name: "flush before status keeps 503 through ResponseController",
			page: func(w http.ResponseWriter, _ *http.Request) {
				_, _ = io.WriteString(w, "flushed")
				if err := http.NewResponseController(w).Flush(); err != nil {
					panic(err)
				}
			},
			want: http.StatusServiceUnavailable, body: "flushed",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := refusing(t, wire.WithRetryAfter(3*time.Second), wire.WithUnavailable(http.HandlerFunc(tc.page)))
			rec := httptest.NewRecorder()
			server.Wrap(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
				t.Error("draining server called handler")
			})).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
			if rec.Code != tc.want {
				t.Fatalf("status = %d, want %d", rec.Code, tc.want)
			}
			if tc.body != "" && rec.Body.String() != tc.body {
				t.Fatalf("body = %q, want %q", rec.Body.String(), tc.body)
			}
			if got := rec.Header().Get("Retry-After"); got != "3" {
				t.Errorf("Retry-After = %q, want 3", got)
			}
			if got := rec.Header().Get("Cache-Control"); got != "no-store" {
				t.Errorf("Cache-Control = %q, want no-store", got)
			}
		})
	}
}

func TestCustomUnavailablePageSeesHeadersAlreadySet(t *testing.T) {
	var seen string
	server := refusing(t, wire.WithRetryAfter(9*time.Second), wire.WithUnavailable(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		seen = w.Header().Get("Retry-After") + "|" + w.Header().Get("Cache-Control")
	})))
	rec := httptest.NewRecorder()
	server.Wrap(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {})).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
	if want := "9|no-store"; seen != want {
		t.Fatalf("page saw headers %q, want %q", seen, want)
	}
}

func TestCustomUnavailablePageHandlesHEAD(t *testing.T) {
	server := refusing(t, wire.WithUnavailable(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodHead {
			t.Errorf("method = %s, want HEAD", r.Method)
		}
		_, _ = io.WriteString(w, "branded")
	})))
	rec := httptest.NewRecorder()
	server.Wrap(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {})).ServeHTTP(rec, httptest.NewRequest(http.MethodHead, "/", nil))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("HEAD status = %d, want 503", rec.Code)
	}
}

func TestCustomUnavailablePageExposesUnwrapForResponseController(t *testing.T) {
	var unwrapped bool
	server := refusing(t, wire.WithUnavailable(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		unwrapped = http.NewResponseController(w).Flush() == nil
	})))
	rec := httptest.NewRecorder()
	server.Wrap(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {})).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
	if !unwrapped {
		t.Fatal("ResponseController Flush failed on the refusal writer")
	}
	if !rec.Flushed {
		t.Fatal("refusal flush did not reach the underlying writer")
	}
}

func TestCustomUnavailablePagePanicFallsBackWithoutLeakingValue(t *testing.T) {
	const secret = "panic-secret-value"
	var logs bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logs, nil))
	server, err := wire.New(wire.WithLogger(logger), wire.WithRetryAfter(5*time.Second), wire.WithUnavailable(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		panic(secret)
	})))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_ = server.BeginDrain(ctx)

	rec := httptest.NewRecorder()
	server.Wrap(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {})).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/private?token=q", nil))
	if err := server.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}

	if strings.Contains(rec.Body.String(), secret) {
		t.Fatalf("body = %q, want the plain fallback without the panic value", rec.Body.String())
	}
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503", rec.Code)
	}
	if got := rec.Header().Get("Retry-After"); got != "5" {
		t.Errorf("Retry-After = %q, want 5", got)
	}
	logText := logs.String()
	if !strings.Contains(logText, `msg="http unavailable handler panic"`) || !strings.Contains(logText, "stack=") {
		t.Fatalf("panic not logged with stack: %q", logText)
	}
	if strings.Contains(logText, secret) || strings.Contains(logText, "token=q") {
		t.Fatalf("log contains panic value or query: %q", logText)
	}
}

func TestCustomUnavailablePanicAfterCommitAbortsSilently(t *testing.T) {
	server := refusing(t, wire.WithUnavailable(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, "partial")
		panic("after commit")
	})))
	rec := httptest.NewRecorder()
	var got any
	func() {
		defer func() { got = recover() }()
		server.Wrap(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {})).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
	}()
	if err, ok := got.(error); !ok || !errors.Is(err, http.ErrAbortHandler) {
		t.Fatalf("panic = %v, want http.ErrAbortHandler", got)
	}
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503", rec.Code)
	}
}

func TestRefusalIsNotAdmittedCountedOrAccessLogged(t *testing.T) {
	var logs bytes.Buffer
	server, err := wire.New(wire.WithLogger(slog.New(slog.NewTextHandler(&logs, nil))), wire.WithUnavailable(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, "branded")
	})))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_ = server.BeginDrain(ctx)
	handler := server.Wrap(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	for range 3 {
		handler.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/", nil))
	}
	if got := server.Status().ActiveStreams; got != 0 {
		t.Fatalf("active streams = %d, want 0 for refusals", got)
	}
	shutdownCtx, stop := context.WithTimeout(context.Background(), 2*time.Second)
	defer stop()
	if err := server.Shutdown(shutdownCtx); err != nil {
		t.Fatalf("shutdown error = %v; refusals must not hold the server open", err)
	}
	if strings.Contains(logs.String(), "http request complete") {
		t.Fatalf("refusal was access logged: %q", logs.String())
	}
}
