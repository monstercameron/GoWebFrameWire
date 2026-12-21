//go:build !js || !wasm

package gateway

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"net/url"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/monstercameron/GoWebFrameWerks/rpc"
)

func TestGatewayRoutesReadinessAndTrustedForwarding(t *testing.T) {
	seen := make(chan http.Header, 2)
	appA := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seen <- r.Header.Clone()
		w.Header().Add("Trailer", "X-App-Trailer")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "app-a")
		w.Header().Set("X-App-Trailer", "complete")
	}))
	t.Cleanup(appA.Close)
	appB := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seen <- r.Header.Clone()
		_, _ = io.WriteString(w, "app-b")
	}))
	t.Cleanup(appB.Close)
	targetA, err := url.Parse(appA.URL)
	if err != nil {
		t.Fatal(err)
	}
	targetB, err := url.Parse(appB.URL)
	if err != nil {
		t.Fatal(err)
	}
	var readyA atomic.Bool
	readyA.Store(true)
	g, err := New(
		WithUpstream("a.example.test", Upstream{Target: targetA, Ready: func(context.Context) error {
			if !readyA.Load() {
				return errors.New("not ready")
			}
			return nil
		}, Limiter: rpc.NewConcurrencyLimiter(rpc.ConcurrencyConfig{MaxInFlight: 2})}),
		WithUpstream("b.example.test", Upstream{Target: targetB, Ready: alwaysReady}),
	)
	if err != nil {
		t.Fatal(err)
	}
	proxy := httptest.NewServer(g.Handler())
	t.Cleanup(proxy.Close)
	client := proxy.Client()
	request := func(host string) *http.Response {
		t.Helper()
		req, err := http.NewRequest(http.MethodGet, proxy.URL+"/", nil)
		if err != nil {
			t.Fatal(err)
		}
		req.Host = host
		resp, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		return resp
	}
	resp := request("a.example.test")
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if got, want := string(body), "app-a"; got != want {
		t.Fatalf("got body %q, want %q", got, want)
	}
	if got, want := resp.Trailer.Get("X-App-Trailer"), "complete"; got != want {
		t.Fatalf("got trailer %q, want %q", got, want)
	}
	first := <-seen
	if got, want := first.Get("X-Forwarded-For"), "127.0.0.1"; got != want {
		t.Fatalf("got forwarded client %q, want %q", got, want)
	}
	if got := first.Get("X-User-ID"); got != "" {
		t.Fatalf("identity header reached app: %q", got)
	}
	resp = request("b.example.test")
	body, err = io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if got, want := string(body), "app-b"; got != want {
		t.Fatalf("got body %q, want %q", got, want)
	}
	<-seen
	readyA.Store(false)
	resp = request("a.example.test")
	resp.Body.Close()
	if got, want := resp.StatusCode, http.StatusServiceUnavailable; got != want {
		t.Fatalf("got status %d, want %d", got, want)
	}
	resp = request("b.example.test")
	resp.Body.Close()
	if got, want := resp.StatusCode, http.StatusOK; got != want {
		t.Fatalf("unrelated host got status %d, want %d", got, want)
	}
	resp = request("unknown.example.test")
	resp.Body.Close()
	if got, want := resp.StatusCode, http.StatusServiceUnavailable; got != want {
		t.Fatalf("got unknown host status %d, want %d", got, want)
	}
}

func TestGatewayAggregateReadiness(t *testing.T) {
	var available atomic.Bool
	target := mustURL(t, "https://backend.example.test")
	down := func(context.Context) error { return errors.New("private failure") }
	g, err := New(WithUpstream("a.example", Upstream{Target: target, Ready: down}), WithUpstream("b.example", Upstream{Target: target, Ready: func(ctx context.Context) error {
		if available.Load() {
			return nil
		}
		return down(ctx)
	}}))
	if err != nil {
		t.Fatal(err)
	}
	if err := g.Ready(t.Context()); err == nil || strings.Contains(err.Error(), "private failure") {
		t.Fatalf("both down got %v, want redacted unavailable error", err)
	}
	available.Store(true)
	if err := g.Ready(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := g.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := g.Ready(t.Context()); err == nil {
		t.Fatal("gateway ready during drain")
	}
}

func TestGatewayRejectsSpoofedForwardingFromUntrustedPeer(t *testing.T) {
	target, err := url.Parse("http://127.0.0.1:1")
	if err != nil {
		t.Fatal(err)
	}
	g, err := New(WithUpstream("a.example.test", Upstream{Target: target, Ready: func(context.Context) error { return nil }}))
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodGet, "http://a.example.test/", nil)
	req.Header.Set("X-Forwarded-For", "192.0.2.1")
	rw := httptest.NewRecorder()
	g.Handler().ServeHTTP(rw, req)
	if got, want := rw.Code, http.StatusBadRequest; got != want {
		t.Fatalf("got status %d, want %d", got, want)
	}
}

func TestGatewayStreamingCancellationAndDrain(t *testing.T) {
	requestCanceled := make(chan struct{})
	app := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain")
		_, _ = io.WriteString(w, "first")
		w.(http.Flusher).Flush()
		<-r.Context().Done()
		close(requestCanceled)
	}))
	t.Cleanup(app.Close)
	target, err := url.Parse(app.URL)
	if err != nil {
		t.Fatal(err)
	}
	g, err := New(WithUpstream("stream.example.test", Upstream{Target: target, Ready: func(context.Context) error { return nil }}))
	if err != nil {
		t.Fatal(err)
	}
	proxy := httptest.NewServer(g.Handler())
	t.Cleanup(proxy.Close)
	ctx, cancelRequest := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancelRequest()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, proxy.URL, nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Host = "stream.example.test"
	resp, err := proxy.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, len("first"))
	if _, err := io.ReadFull(resp.Body, buf); err != nil {
		t.Fatal(err)
	}
	if got, want := string(buf), "first"; got != want {
		t.Fatalf("got first stream chunk %q, want %q", got, want)
	}
	cancelRequest()
	_ = resp.Body.Close()
	select {
	case <-requestCanceled:
	case <-time.After(2 * time.Second):
		t.Fatal("upstream request was not canceled")
	}

	if err := g.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
	postDrain := httptest.NewRecorder()
	postRequest := httptest.NewRequest(http.MethodGet, "http://stream.example.test/", nil)
	g.Handler().ServeHTTP(postDrain, postRequest)
	if got, want := postDrain.Code, http.StatusServiceUnavailable; got != want {
		t.Fatalf("got post-drain status %d, want %d", got, want)
	}
}

func TestGatewayTrustedProxyRebuildsHeaders(t *testing.T) {
	seen := make(chan http.Header, 1)
	app := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seen <- r.Header.Clone()
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(app.Close)
	target, err := url.Parse(app.URL)
	if err != nil {
		t.Fatal(err)
	}
	g, err := New(
		WithTrustedProxies(mustPrefix(t, "127.0.0.0/8")),
		WithUpstream("public.example.test", Upstream{Target: target, Ready: func(context.Context) error { return nil }}),
	)
	if err != nil {
		t.Fatal(err)
	}
	proxy := httptest.NewServer(g.Handler())
	t.Cleanup(proxy.Close)
	req, err := http.NewRequest(http.MethodGet, proxy.URL, nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Host = "internal.service"
	req.Header.Set("X-Forwarded-Host", "public.example.test")
	req.Header.Set("X-Forwarded-Proto", "https")
	req.Header.Set("X-Forwarded-For", "198.51.100.8, 127.0.0.2")
	req.Header.Set("X-User-ID", "spoofed")
	resp, err := proxy.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if got, want := resp.StatusCode, http.StatusNoContent; got != want {
		t.Fatalf("got status %d, want %d", got, want)
	}
	headers := <-seen
	if got, want := headers.Get("X-Forwarded-For"), "198.51.100.8"; got != want {
		t.Fatalf("got reconstructed client %q, want %q", got, want)
	}
	if got, want := headers.Get("X-Forwarded-Host"), "public.example.test"; got != want {
		t.Fatalf("got reconstructed host %q, want %q", got, want)
	}
	if got, want := headers.Get("X-Forwarded-Proto"), "https"; got != want {
		t.Fatalf("got reconstructed scheme %q, want %q", got, want)
	}
	if strings.TrimSpace(headers.Get("X-User-ID")) != "" {
		t.Fatalf("spoofed identity header reached app: %q", headers.Get("X-User-ID"))
	}
}

func TestGatewayProxyStripsConnectionNominatedHeadersWithoutMutatingCaller(t *testing.T) {
	seen := make(chan http.Header, 1)
	app := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seen <- r.Header.Clone()
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(app.Close)
	target, err := url.Parse(app.URL)
	if err != nil {
		t.Fatal(err)
	}
	g, err := New(WithUpstream("safe.example.test", Upstream{Target: target, Ready: alwaysReady}))
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodGet, "http://safe.example.test/path", nil)
	req.Header.Set("Connection", "X-Connection-Nominated")
	req.Header.Set("X-Connection-Nominated", "must-not-reach-upstream")
	before := req.Header.Clone()
	rw := httptest.NewRecorder()
	g.Handler().ServeHTTP(rw, req)
	if got, want := rw.Code, http.StatusNoContent; got != want {
		t.Fatalf("got status %d, want %d", got, want)
	}
	if !reflect.DeepEqual(req.Header, before) {
		t.Fatalf("caller headers changed: got %#v, want %#v", req.Header, before)
	}
	got := <-seen
	for _, name := range []string{"Connection", "X-Connection-Nominated"} {
		if value := got.Get(name); value != "" {
			t.Errorf("header %q reached upstream with value %q", name, value)
		}
	}
	if value := got.Get("X-Forwarded-For"); value != "192.0.2.1" {
		t.Errorf("got rebuilt X-Forwarded-For %q, want socket peer address 192.0.2.1", value)
	}
}

func TestGatewayRequestCancellationCancelsReadiness(t *testing.T) {
	started := make(chan struct{})
	canceled := make(chan struct{})
	g, err := New(WithUpstream("ready.example.test", Upstream{Target: mustURL(t, "http://127.0.0.1:1"), Ready: func(ctx context.Context) error {
		close(started)
		<-ctx.Done()
		close(canceled)
		return ctx.Err()
	}}))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	req := httptest.NewRequest(http.MethodGet, "http://ready.example.test/", nil).WithContext(ctx)
	done := make(chan int, 1)
	go func() {
		rw := httptest.NewRecorder()
		g.Handler().ServeHTTP(rw, req)
		done <- rw.Code
	}()
	<-started
	cancel()
	select {
	case <-canceled:
	case <-time.After(2 * time.Second):
		t.Fatal("readiness check did not observe request cancellation")
	}
	if got, want := <-done, http.StatusServiceUnavailable; got != want {
		t.Fatalf("got status %d, want %d", got, want)
	}
	if err := g.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func TestGatewayRejectsInvalidHostsAndTargets(t *testing.T) {
	for _, host := range []string{"example.test:0", "example.test:65536", "example.test:abc", "example.test:+80", "::1", "[::1]:", "[::1]:+80", "bad_name.test", "[2001:db8::1"} {
		t.Run("host/"+host, func(t *testing.T) {
			_, err := New(WithUpstream(host, Upstream{Target: mustURL(t, "http://127.0.0.1"), Ready: alwaysReady}))
			if err == nil {
				t.Fatal("New accepted invalid host")
			}
		})
	}
	for _, tc := range []struct {
		name   string
		target *url.URL
	}{
		{name: "zero port", target: mustURL(t, "http://example.test:0")},
		{name: "port out of range", target: mustURL(t, "http://example.test:65536")},
		{name: "malformed IPv6", target: &url.URL{Scheme: "http", Host: "[2001:db8::1"}},
		{name: "invalid DNS", target: mustURL(t, "http://bad_name.test")},
	} {
		t.Run("target/"+tc.name, func(t *testing.T) {
			_, err := New(WithUpstream("valid.example.test", Upstream{Target: tc.target, Ready: alwaysReady}))
			if err == nil {
				t.Fatal("New accepted invalid target")
			}
		})
	}
	for input, want := range map[string]string{"[2001:db8::1]": "[2001:db8::1]", "[2001:db8::1]:443": "[2001:db8::1]:443", "EXAMPLE.TEST.:080": "example.test:80", "127.0.0.1:8080": "127.0.0.1:8080"} {
		got, err := normalizeHost(input)
		if err != nil {
			t.Fatalf("normalizeHost(%q): %v", input, err)
		}
		if got != want {
			t.Errorf("normalizeHost(%q) = %q, want %q", input, got, want)
		}
	}
}

func TestGatewayConnectRoutesHostsOnOneListener(t *testing.T) {
	backendA := connectBackend(t, "A")
	backendB := connectBackend(t, "B")
	g, err := New(
		WithUpstream("connect-a.example.test:443", Upstream{Target: mustURL(t, "http://"+backendA.Addr().String()), Ready: alwaysReady}),
		WithUpstream("connect-b.example.test:443", Upstream{Target: mustURL(t, "http://"+backendB.Addr().String()), Ready: alwaysReady}),
	)
	if err != nil {
		t.Fatal(err)
	}
	listener := httptest.NewServer(g.Handler())
	t.Cleanup(listener.Close)
	t.Cleanup(func() {
		if err := g.Shutdown(context.Background()); err != nil {
			t.Errorf("Gateway.Shutdown() error = %v", err)
		}
	})
	for _, tc := range []struct {
		host string
		want string
	}{
		{host: "connect-a.example.test", want: "A"},
		{host: "connect-b.example.test", want: "B"},
	} {
		t.Run(tc.host, func(t *testing.T) {
			response, conn := openConnect(t, listener.URL, tc.host+":443")
			defer conn.Close()
			if got, want := response.StatusCode, http.StatusOK; got != want {
				body, _ := io.ReadAll(response.Body)
				t.Fatalf("CONNECT status = %d, body %q, want %d", got, body, want)
			}
			marker := make([]byte, 1)
			if _, err := io.ReadFull(response.Body, marker); err != nil {
				t.Fatal(err)
			}
			if got := string(marker); got != tc.want {
				t.Fatalf("routed marker = %q, want %q", got, tc.want)
			}
			if _, err := io.WriteString(conn, "ping"); err != nil {
				t.Fatal(err)
			}
			pong := make([]byte, 4)
			if _, err := io.ReadFull(response.Body, pong); err != nil {
				t.Fatal(err)
			}
			if got, want := string(pong), "ping"; got != want {
				t.Fatalf("tunnel payload = %q, want %q", got, want)
			}
		})
	}
}

func TestGatewayConnectShutdownCancelsTunnel(t *testing.T) {
	accepted := make(chan net.Conn, 1)
	backend, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = backend.Close() })
	go func() {
		conn, err := backend.Accept()
		if err != nil {
			return
		}
		accepted <- conn
		reader := bufio.NewReader(conn)
		request, err := http.ReadRequest(reader)
		if err != nil || request.Method != http.MethodConnect {
			_ = conn.Close()
			return
		}
		_, _ = io.WriteString(conn, "HTTP/1.1 200 Connection Established\r\n\r\nready")
		_, _ = io.Copy(io.Discard, reader)
		_ = conn.Close()
	}()
	g, err := New(WithUpstream("drain.example.test:443", Upstream{Target: mustURL(t, "http://"+backend.Addr().String()), Ready: alwaysReady}))
	if err != nil {
		t.Fatal(err)
	}
	listener := httptest.NewServer(g.Handler())
	t.Cleanup(listener.Close)
	response, client := openConnect(t, listener.URL, "drain.example.test:443")
	defer client.Close()
	if response.StatusCode != http.StatusOK {
		t.Fatalf("CONNECT status = %d, want %d", response.StatusCode, http.StatusOK)
	}
	ready := make([]byte, len("ready"))
	if _, err := io.ReadFull(response.Body, ready); err != nil || string(ready) != "ready" {
		t.Fatalf("tunnel ready marker = %q, error %v", ready, err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	defer cancel()
	if err := g.Shutdown(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("Shutdown() error = %v, want canceled drain for active tunnel", err)
	}
	select {
	case conn := <-accepted:
		_ = conn.SetReadDeadline(time.Now().Add(time.Second))
		if _, err := bufio.NewReader(conn).ReadByte(); err == nil {
			t.Fatal("upstream tunnel remained open after shutdown cancellation")
		}
		_ = conn.Close()
	case <-time.After(time.Second):
		t.Fatal("upstream connection was not accepted")
	}
}

func connectBackend(t *testing.T, marker string) net.Listener {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go func() {
				defer conn.Close()
				request, err := http.ReadRequest(bufio.NewReader(conn))
				if err != nil || request.Method != http.MethodConnect {
					return
				}
				_, _ = io.WriteString(conn, "HTTP/1.1 200 Connection Established\r\n\r\n"+marker)
				_, _ = io.Copy(conn, conn)
			}()
		}
	}()
	return listener
}

func openConnect(t *testing.T, address, host string) (*http.Response, net.Conn) {
	t.Helper()
	u, err := url.Parse(address)
	if err != nil {
		t.Fatal(err)
	}
	conn, err := net.Dial("tcp", u.Host)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fmt.Fprintf(conn, "CONNECT %s HTTP/1.1\r\nHost: %s\r\n\r\n", host, host); err != nil {
		conn.Close()
		t.Fatal(err)
	}
	reader := bufio.NewReader(conn)
	response, err := http.ReadResponse(reader, &http.Request{Method: http.MethodConnect})
	if err != nil {
		conn.Close()
		t.Fatal(err)
	}
	response.Body = io.NopCloser(reader)
	return response, conn
}

func mustURL(t *testing.T, raw string) *url.URL {
	t.Helper()
	u, err := url.Parse(raw)
	if err != nil {
		t.Fatal(err)
	}
	return u
}

func TestGatewayLimitsAreIsolatedPerHost(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{}, 1)
	appA := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		close(started)
		<-release
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(appA.Close)
	appB := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(appB.Close)
	targetA, err := url.Parse(appA.URL)
	if err != nil {
		t.Fatal(err)
	}
	targetB, err := url.Parse(appB.URL)
	if err != nil {
		t.Fatal(err)
	}
	g, err := New(
		WithUpstream("a.example.test", Upstream{Target: targetA, Ready: alwaysReady, Limiter: rpc.NewConcurrencyLimiter(rpc.ConcurrencyConfig{MaxInFlight: 1})}),
		WithUpstream("b.example.test", Upstream{Target: targetB, Ready: alwaysReady, Limiter: rpc.NewConcurrencyLimiter(rpc.ConcurrencyConfig{MaxInFlight: 1})}),
	)
	if err != nil {
		t.Fatal(err)
	}
	proxy := httptest.NewServer(g.Handler())
	t.Cleanup(proxy.Close)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	defer close(release)
	do := func(host string) (int, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, proxy.URL, nil)
		if err != nil {
			return 0, err
		}
		req.Host = host
		resp, err := proxy.Client().Do(req)
		if err != nil {
			return 0, err
		}
		return resp.StatusCode, resp.Body.Close()
	}
	first := make(chan error, 1)
	go func() {
		code, err := do("a.example.test")
		if err == nil && code != http.StatusNoContent {
			err = errors.New("first request failed")
		}
		first <- err
	}()
	select {
	case <-started:
	case err := <-first:
		t.Fatalf("first request returned before admission: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	for host, want := range map[string]int{"a.example.test": http.StatusServiceUnavailable, "b.example.test": http.StatusNoContent} {
		got, err := do(host)
		if err != nil || got != want {
			t.Fatalf("%s got %d, %v, want %d, nil", host, got, err, want)
		}
	}
	release <- struct{}{}
	if err := <-first; err != nil {
		t.Fatal(err)
	}
}

func TestGatewayShutdownCancelsActiveRequest(t *testing.T) {
	upstreamCanceled := make(chan struct{})
	app := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.(http.Flusher).Flush()
		<-r.Context().Done()
		close(upstreamCanceled)
	}))
	t.Cleanup(app.Close)
	target, err := url.Parse(app.URL)
	if err != nil {
		t.Fatal(err)
	}
	g, err := New(WithUpstream("stream.example.test", Upstream{Target: target, Ready: alwaysReady}))
	if err != nil {
		t.Fatal(err)
	}
	proxy := httptest.NewServer(g.Handler())
	t.Cleanup(proxy.Close)
	req, err := http.NewRequest(http.MethodGet, proxy.URL, nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Host = "stream.example.test"
	clientCtx, stop := context.WithTimeout(t.Context(), 5*time.Second)
	defer stop()
	resp, err := proxy.Client().Do(req.WithContext(clientCtx))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer resp.Body.Close()
	cancel()
	if err := g.Shutdown(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("got shutdown error %v, want context.Canceled", err)
	}
	probe := httptest.NewRecorder()
	g.Handler().ServeHTTP(probe, httptest.NewRequest(http.MethodGet, "http://stream.example.test/", nil))
	if probe.Code != http.StatusServiceUnavailable {
		t.Fatalf("post-drain status = %d, want 503", probe.Code)
	}
	select {
	case <-upstreamCanceled:
	case <-time.After(2 * time.Second):
		t.Fatal("shutdown did not cancel upstream request")
	}
}

func TestGatewayRejectsMalformedTrustedChain(t *testing.T) {
	g, err := New(WithTrustedProxies(mustPrefix(t, "192.0.2.0/24")), WithUpstream("app.example", Upstream{Target: mustURL(t, "http://127.0.0.1:1"), Ready: alwaysReady}))
	if err != nil {
		t.Fatal(err)
	}
	for _, value := range []string{"", "bad, 198.51.100.1", "fe80::1%lo", "198.51.100.1, "} {
		req := httptest.NewRequest(http.MethodGet, "http://app.example/", nil)
		req.Header.Set("X-Forwarded-For", value)
		rw := httptest.NewRecorder()
		g.Handler().ServeHTTP(rw, req)
		if rw.Code != http.StatusBadRequest {
			t.Errorf("chain %q got %d, want 400", value, rw.Code)
		}
	}
}

func FuzzGatewayHost(f *testing.F) {
	for _, seed := range []string{"127.0.0.1:80", "[2001:db8::1]", "EXAMPLE.TEST.:080", "::1", "bad.test:", "a..b", "[::1]:+80"} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, raw string) {
		host, err := normalizeHost(raw)
		if err != nil {
			return
		}
		again, err := normalizeHost(host)
		if err != nil || again != host {
			t.Fatalf("normalizeHost(%q) became %q then %q, %v", raw, host, again, err)
		}
		u, err := url.Parse("https://" + host)
		if err != nil || u.Host != host || u.User != nil || u.Path != "" {
			t.Fatalf("invalid authority %q from %q", host, raw)
		}
	})
}

func alwaysReady(context.Context) error { return nil }

func mustPrefix(t *testing.T, value string) netip.Prefix {
	t.Helper()
	prefix, err := netip.ParsePrefix(value)
	if err != nil {
		t.Fatal(err)
	}
	return prefix
}
