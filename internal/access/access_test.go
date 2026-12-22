//go:build !js || !wasm

package access

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestWrapTracksSafeRequestAndPreservesHeaders(t *testing.T) {
	var logs bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logs, nil))
	h := Wrap(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set(requestIDHeader, "caller-controlled")
		w.Header().Add("Set-Cookie", "a=1")
		w.Header().Add("Set-Cookie", "b=2")
		w.WriteHeader(http.StatusAccepted)
		_, _ = io.WriteString(w, "ok")
	}), logger)
	req := httptest.NewRequest(http.MethodGet, "http://example.test/private?token=secret", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if got := rec.Code; got != http.StatusAccepted {
		t.Fatalf("status = %d, want %d", got, http.StatusAccepted)
	}
	if got := rec.Header().Values("Set-Cookie"); len(got) != 2 {
		t.Fatalf("Set-Cookie values = %v, want two values", got)
	}
	id := rec.Header().Get(requestIDHeader)
	if !SafeRequestID(id) {
		t.Fatalf("response request ID = %q, want a safe generated ID", id)
	}
	if strings.Contains(logs.String(), "secret") || strings.Contains(logs.String(), "example.test") {
		t.Fatalf("log contains query or host data: %q", logs.String())
	}
	if !strings.Contains(logs.String(), "path=/private") {
		t.Fatalf("log lacks request path: %q", logs.String())
	}
	if !strings.Contains(logs.String(), id) || !strings.Contains(logs.String(), "status=202") {
		t.Fatalf("log lacks safe completion fields: %q", logs.String())
	}
}

func TestWrapReplacesUnsafeIDAndRecoversBeforeCommit(t *testing.T) {
	var logs bytes.Buffer
	h := Wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Set-Cookie", "secret=not-sent")
		panic("payload and credential must not be logged")
	}), slog.New(slog.NewTextHandler(&logs, nil)))
	req := httptest.NewRequest(http.MethodPost, "http://example.test/?password=hidden", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if got := rec.Code; got != http.StatusInternalServerError {
		t.Fatalf("status = %d, want 500", got)
	}
	if got := rec.Header().Get("Set-Cookie"); got != "" {
		t.Fatalf("panic response retained Set-Cookie %q", got)
	}
	id := rec.Header().Get(requestIDHeader)
	if !SafeRequestID(id) {
		t.Fatalf("generated request ID = %q, want a safe replacement", id)
	}
	if strings.Contains(logs.String(), "payload") || strings.Contains(logs.String(), "credential") || strings.Contains(logs.String(), "password") {
		t.Fatalf("log contains sensitive input: %q", logs.String())
	}
}

func TestWrapPreservesInformationalHeadersAndTrailers(t *testing.T) {
	var gotCodes []int
	w := &statusWriter{header: make(http.Header), writeHeader: func(code int) {
		gotCodes = append(gotCodes, code)
	}}
	tw := &trackingWriter{ResponseWriter: w}
	tw.Header().Add("Link", "</a>; rel=preload")
	tw.WriteHeader(http.StatusEarlyHints)
	tw.Header().Set("Trailer", "X-Stream-End")
	tw.WriteHeader(http.StatusOK)
	_, _ = io.WriteString(tw, "body")
	w.Header().Set("X-Stream-End", "done")
	if got := gotCodes; len(got) != 2 || got[0] != http.StatusEarlyHints || got[1] != http.StatusOK {
		t.Fatalf("statuses = %v, want [103 200]", got)
	}

	h := Wrap(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Trailer", "X-Stream-End")
		_, _ = io.WriteString(w, "body")
		w.Header().Set("X-Stream-End", "done")
	}), nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
	if got := rec.Result().Trailer.Get("X-Stream-End"); got != "done" {
		t.Fatalf("trailer = %q, want done", got)
	}
}

type statusWriter struct {
	header      http.Header
	writeHeader func(int)
}

func (w *statusWriter) Header() http.Header         { return w.header }
func (w *statusWriter) WriteHeader(code int)        { w.writeHeader(code) }
func (w *statusWriter) Write(p []byte) (int, error) { return len(p), nil }

func TestWrapAbortsAfterCommitAndPropagatesAbort(t *testing.T) {
	for _, tc := range []struct {
		name       string
		panicValue any
	}{
		{name: "committed panic", panicValue: "failure"},
		{name: "abort handler", panicValue: http.ErrAbortHandler},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := Wrap(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(http.StatusAccepted)
				panic(tc.panicValue)
			}), nil)
			rec := httptest.NewRecorder()
			var got any
			func() {
				defer func() { got = recover() }()
				h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
			}()
			if err, ok := got.(error); !ok || !errors.Is(err, http.ErrAbortHandler) {
				t.Fatalf("panic = %v, want http.ErrAbortHandler", got)
			}
			if rec.Code != http.StatusAccepted {
				t.Fatalf("status = %d, want 202", rec.Code)
			}
		})
	}
}

func TestWrapStreamsBeforeHandlerReturns(t *testing.T) {
	flushed := make(chan struct{})
	finish := make(chan struct{})
	var finishOnce sync.Once
	release := func() { finishOnce.Do(func() { close(finish) }) }
	server := httptest.NewServer(Wrap(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, "first")
		w.(http.Flusher).Flush()
		close(flushed)
		<-finish
		_, _ = io.WriteString(w, "last")
	}), nil))
	t.Cleanup(func() {
		release()
		server.Close()
	})
	resp, err := http.Get(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	select {
	case <-flushed:
	case <-time.After(3 * time.Second):
		t.Fatal("handler did not flush before it returned")
	}
	buf := make([]byte, len("first"))
	if _, err := io.ReadFull(resp.Body, buf); err != nil {
		t.Fatal(err)
	}
	if got := string(buf); got != "first" {
		t.Fatalf("stream prefix = %q, want first", got)
	}
	release()
	last, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	if got := string(last); got != "last" {
		t.Fatalf("stream suffix = %q, want last", got)
	}
}

func TestWrapPreservesHTTP11Hijack(t *testing.T) {
	server := httptest.NewServer(Wrap(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		conn, rw, err := w.(http.Hijacker).Hijack()
		if err != nil {
			return
		}
		defer conn.Close()
		_, _ = rw.WriteString("HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: test\r\n\r\nready")
		_ = rw.Flush()
	}), nil))
	t.Cleanup(server.Close)
	conn, err := net.Dial("tcp", strings.TrimPrefix(server.URL, "http://"))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_, err = io.WriteString(conn, "GET / HTTP/1.1\r\nHost: example.test\r\nConnection: Upgrade\r\nUpgrade: test\r\n\r\n")
	if err != nil {
		t.Fatal(err)
	}
	_ = conn.SetReadDeadline(time.Now().Add(3 * time.Second))
	line, err := bufio.NewReader(conn).ReadString('\n')
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(line, "HTTP/1.1 101 ") {
		t.Fatalf("upgrade status line = %q, want 101", line)
	}
}

func TestWrapRequestCancellationReachesHandler(t *testing.T) {
	canceled := make(chan struct{})
	server := httptest.NewServer(Wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.(http.Flusher).Flush()
		<-r.Context().Done()
		close(canceled)
	}), nil))
	t.Cleanup(server.Close)
	req, err := http.NewRequest(http.MethodGet, server.URL, nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	select {
	case <-canceled:
	case <-time.After(3 * time.Second):
		t.Fatal("handler did not observe client disconnect")
	}
}
