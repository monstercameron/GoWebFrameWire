//go:build !js || !wasm

package wire_test

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	wire "github.com/monstercameron/GoWebFrameWire/wire"
)

func responseControllerMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		next.ServeHTTP(unwrapWriter{ResponseWriter: w}, r)
	})
}

type unwrapWriter struct{ http.ResponseWriter }

func (w unwrapWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func awaitSignal(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for %s", what)
	}
}

func TestChainResponseControllerFlushAndTrailersOverHTTP(t *testing.T) {
	flushed := make(chan struct{})
	continueResponse := make(chan struct{})
	server := httptest.NewServer(wire.Chain(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Add("Trailer", "X-Final")
		if _, err := io.WriteString(w, "first"); err != nil {
			return
		}
		if err := http.NewResponseController(w).Flush(); err != nil {
			t.Errorf("Flush() error = %v", err)
			return
		}
		close(flushed)
		select {
		case <-continueResponse:
		case <-r.Context().Done():
			return
		}
		w.Header().Set("X-Final", "complete")
		_, _ = io.WriteString(w, "second")
	}), responseControllerMiddleware))
	defer server.Close()

	resp, err := http.Get(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	awaitSignal(t, flushed, "handler flush")
	first := make([]byte, len("first"))
	if _, err := io.ReadFull(resp.Body, first); err != nil {
		t.Fatalf("read flushed bytes: %v", err)
	}
	if got := string(first); got != "first" {
		t.Errorf("got flushed body %q, want %q", got, "first")
	}
	close(continueResponse)
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	if got, want := string(body), "second"; got != want {
		t.Errorf("got remaining body %q, want %q", got, want)
	}
	if got, want := resp.Trailer.Get("X-Final"), "complete"; got != want {
		t.Errorf("got trailer %q, want %q", got, want)
	}
}

func TestChainResponseControllerFlushAndTrailersOverHTTP2(t *testing.T) {
	flushed := make(chan struct{})
	continueResponse := make(chan struct{})
	server := httptest.NewUnstartedServer(wire.Chain(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Add("Trailer", "X-Final")
		if _, err := io.WriteString(w, "first"); err != nil {
			return
		}
		if err := http.NewResponseController(w).Flush(); err != nil {
			t.Errorf("Flush() error = %v", err)
			return
		}
		close(flushed)
		select {
		case <-continueResponse:
		case <-r.Context().Done():
			return
		}
		w.Header().Set("X-Final", "complete")
		_, _ = io.WriteString(w, "second")
	}), responseControllerMiddleware))
	server.EnableHTTP2 = true
	server.StartTLS()
	defer server.Close()

	client := server.Client()
	resp, err := client.Get(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.ProtoMajor != 2 {
		t.Fatalf("response protocol = %q, want HTTP/2", resp.Proto)
	}
	awaitSignal(t, flushed, "HTTP/2 handler flush")
	first := make([]byte, len("first"))
	if _, err := io.ReadFull(resp.Body, first); err != nil {
		t.Fatalf("read flushed HTTP/2 bytes: %v", err)
	}
	if got := string(first); got != "first" {
		t.Errorf("got flushed HTTP/2 body %q, want %q", got, "first")
	}
	close(continueResponse)
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	if got, want := string(body), "second"; got != want {
		t.Errorf("got remaining HTTP/2 body %q, want %q", got, want)
	}
	if got, want := resp.Trailer.Get("X-Final"), "complete"; got != want {
		t.Errorf("got HTTP/2 trailer %q, want %q", got, want)
	}
}

func TestChainRequestCancellationOnClientDisconnect(t *testing.T) {
	started := make(chan struct{})
	canceled := make(chan struct{})
	server := httptest.NewServer(wire.Chain(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		close(started)
		<-r.Context().Done()
		close(canceled)
	}), responseControllerMiddleware))
	defer server.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, server.URL, nil)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		resp, err := http.DefaultClient.Do(request)
		if err == nil {
			_ = resp.Body.Close()
		}
	}()
	awaitSignal(t, started, "request handler start")
	cancel()
	awaitSignal(t, canceled, "request context cancellation")
	awaitSignal(t, done, "client request completion")
}

func TestChainHijackOverHTTP11(t *testing.T) {
	upgraded := make(chan struct{})
	handler := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		conn, rw, err := http.NewResponseController(w).Hijack()
		if err != nil {
			t.Errorf("Hijack() error = %v", err)
			return
		}
		defer conn.Close()
		_, err = rw.WriteString("HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: test\r\n\r\nready")
		if err != nil {
			t.Errorf("write upgrade: %v", err)
			return
		}
		if err := rw.Flush(); err != nil {
			t.Errorf("flush upgrade: %v", err)
			return
		}
		close(upgraded)
	})
	server := httptest.NewServer(wire.Chain(handler, responseControllerMiddleware))
	defer server.Close()

	address := strings.TrimPrefix(server.URL, "http://")
	conn, err := net.DialTimeout("tcp", address, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if _, err := fmt.Fprintf(conn, "GET / HTTP/1.1\r\nHost: %s\r\nConnection: Upgrade\r\nUpgrade: test\r\n\r\n", address); err != nil {
		t.Fatal(err)
	}
	reader := bufio.NewReader(conn)
	resp, err := http.ReadResponse(reader, &http.Request{Method: http.MethodGet})
	if err != nil {
		t.Fatal(err)
	}
	if got, want := resp.StatusCode, http.StatusSwitchingProtocols; got != want {
		t.Fatalf("got status %d, want %d", got, want)
	}
	ready := make([]byte, len("ready"))
	if _, err := io.ReadFull(reader, ready); err != nil {
		t.Fatalf("read upgraded data: %v", err)
	}
	if got := string(ready); got != "ready" {
		t.Errorf("got upgraded payload %q, want %q", got, "ready")
	}
	awaitSignal(t, upgraded, "upgrade handler completion")
}

func TestChainErrAbortHandlerRunsMiddlewareCleanup(t *testing.T) {
	cleaned := make(chan struct{})
	middleware := func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			defer close(cleaned)
			next.ServeHTTP(w, r)
		})
	}
	server := httptest.NewServer(wire.Chain(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		panic(http.ErrAbortHandler)
	}), middleware))
	defer server.Close()

	resp, err := http.Get(server.URL)
	if err == nil {
		_ = resp.Body.Close()
		t.Fatal("got successful response, want aborted HTTP connection")
	}
	awaitSignal(t, cleaned, "middleware cleanup after ErrAbortHandler")
}

func TestChainPanicAfterCommitDoesNotAppendResponse(t *testing.T) {
	cleaned := make(chan struct{})
	committed := make(chan struct{})
	panicNow := make(chan struct{})
	var panicOnce sync.Once
	releasePanic := func() { panicOnce.Do(func() { close(panicNow) }) }
	t.Cleanup(releasePanic)
	middleware := func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			defer close(cleaned)
			next.ServeHTTP(w, r)
		})
	}
	server := httptest.NewServer(wire.Chain(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusAccepted)
		_, _ = io.WriteString(w, "committed")
		if err := http.NewResponseController(w).Flush(); err != nil {
			t.Errorf("Flush() error = %v", err)
			return
		}
		close(committed)
		<-panicNow
		panic("handler failure")
	}), middleware))
	defer server.Close()

	respCh := make(chan *http.Response, 1)
	errCh := make(chan error, 1)
	go func() {
		resp, err := http.Get(server.URL)
		if err != nil {
			errCh <- err
			return
		}
		respCh <- resp
	}()
	awaitSignal(t, committed, "response commitment")
	var resp *http.Response
	select {
	case resp = <-respCh:
	case err := <-errCh:
		t.Fatalf("Get() error before committed response: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for committed response")
	}
	releasePanic()
	if resp == nil {
		t.Fatal("response is nil")
	}
	body, readErr := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if got, want := resp.StatusCode, http.StatusAccepted; got != want {
		t.Errorf("status = %d, want %d", got, want)
	}
	if got, want := string(body), "committed"; got != want {
		t.Errorf("body = %q, want %q", got, want)
	}
	if readErr == nil {
		t.Error("response read error = nil, want connection termination after committed panic")
	}
	awaitSignal(t, cleaned, "middleware cleanup after committed panic")
}

func TestChainPreservesMultipleCookieHeaders(t *testing.T) {
	server := httptest.NewServer(wire.Chain(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.SetCookie(w, &http.Cookie{Name: "session", Value: "one", Path: "/"})
		http.SetCookie(w, &http.Cookie{Name: "csrf", Value: "two", Path: "/"})
	}), responseControllerMiddleware))
	defer server.Close()

	resp, err := http.Get(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	cookies := resp.Cookies()
	if got, want := len(cookies), 2; got != want {
		t.Fatalf("got %d cookies, want %d", got, want)
	}
	if cookies[0].Name != "session" || cookies[1].Name != "csrf" {
		t.Errorf("got cookie names %q and %q, want session and csrf", cookies[0].Name, cookies[1].Name)
	}
}

func TestChainServeMuxGroupsKeepMiddlewareIndependent(t *testing.T) {
	root := http.NewServeMux()
	group := func(value string) http.Handler {
		mux := http.NewServeMux()
		mux.HandleFunc("GET /", func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusNoContent)
		})
		return wire.Chain(mux, func(next http.Handler) http.Handler {
			return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("X-Group", value)
				next.ServeHTTP(w, r)
			})
		})
	}
	root.Handle("/a/", http.StripPrefix("/a", group("a")))
	root.Handle("/b/", http.StripPrefix("/b", group("b")))
	server := httptest.NewServer(root)
	defer server.Close()

	for _, tt := range []struct{ path, want string }{{"/a/", "a"}, {"/b/", "b"}} {
		resp, err := http.Get(server.URL + tt.path)
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		if got := resp.Header.Get("X-Group"); got != tt.want {
			t.Errorf("%s: got group %q, want %q", tt.path, got, tt.want)
		}
	}
}

func TestChainStreamingBackpressureWithBoundedTCPBuffers(t *testing.T) {
	// A sub-segment receive window forces repeated TCP window probes on
	// Linux. Bound both sockets well below the payload while still allowing
	// multiple loopback segments to make progress once reads resume.
	const (
		socketBytes = 128 << 10
		chunkBytes  = 64 << 10
		chunks      = 256
	)
	writeDone := make(chan struct{})
	started := make(chan struct{})
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	server := &http.Server{
		Handler: wire.Chain(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			close(started)
			controller := http.NewResponseController(w)
			w.Header().Set("Content-Type", "application/octet-stream")
			chunk := strings.Repeat("x", chunkBytes)
			for i := 0; i < chunks; i++ {
				if _, err := io.WriteString(w, chunk); err != nil {
					t.Errorf("write chunk %d: %v", i, err)
					return
				}
				if err := controller.Flush(); err != nil {
					t.Errorf("flush chunk %d: %v", i, err)
					return
				}
			}
			close(writeDone)
		}), responseControllerMiddleware),
		ConnContext: func(ctx context.Context, conn net.Conn) context.Context {
			if tcp, ok := conn.(*net.TCPConn); ok {
				if err := tcp.SetWriteBuffer(socketBytes); err != nil {
					t.Errorf("SetWriteBuffer() error = %v", err)
				}
			}
			return ctx
		},
	}
	serveDone := make(chan struct{})
	go func() {
		defer close(serveDone)
		_ = server.Serve(listener)
	}()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := server.Shutdown(ctx); err != nil && !errors.Is(err, net.ErrClosed) {
			t.Errorf("Shutdown() error = %v", err)
		}
		awaitSignal(t, serveDone, "HTTP server shutdown")
	})

	conn, err := net.DialTimeout("tcp", listener.Addr().String(), 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if tcp, ok := conn.(*net.TCPConn); ok {
		if err := tcp.SetReadBuffer(socketBytes); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := io.WriteString(conn, "GET / HTTP/1.1\r\nHost: test\r\n\r\n"); err != nil {
		t.Fatal(err)
	}
	awaitSignal(t, started, "stream handler start")
	reader := bufio.NewReader(conn)
	resp, err := http.ReadResponse(reader, &http.Request{Method: http.MethodGet})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-writeDone:
		t.Fatal("stream writer completed before the unread client drained the bounded TCP buffers")
	case <-time.After(100 * time.Millisecond):
	}
	if err := conn.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	n, err := io.Copy(io.Discard, resp.Body)
	if err != nil || n != chunks*chunkBytes {
		t.Fatalf("drain got %d bytes, %v, want %d bytes, nil", n, err, chunks*chunkBytes)
	}
	awaitSignal(t, writeDone, "stream writer after client drain")
}
