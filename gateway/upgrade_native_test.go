//go:build !js || !wasm

package gateway

import (
	"bufio"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"
)

func TestGatewayHTTPUpgradeAndCanceledShutdown(t *testing.T) {
	upstreamClosed := make(chan error, 1)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hijacker, ok := w.(http.Hijacker)
		if !ok {
			http.Error(w, "hijacking unavailable", http.StatusInternalServerError)
			return
		}
		conn, rw, err := hijacker.Hijack()
		if err != nil {
			return
		}
		defer conn.Close()
		if err := conn.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
			upstreamClosed <- err
			return
		}
		if _, err := rw.WriteString("HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: test-proto\r\n\r\n"); err != nil {
			upstreamClosed <- err
			return
		}
		if err := rw.Flush(); err != nil {
			upstreamClosed <- err
			return
		}
		request := make([]byte, 4)
		if _, err := io.ReadFull(rw, request); err != nil {
			upstreamClosed <- err
			return
		}
		if string(request) != "ping" {
			upstreamClosed <- errors.New("unexpected upgraded request payload")
			return
		}
		if _, err := rw.WriteString("pong"); err != nil {
			upstreamClosed <- err
			return
		}
		if err := rw.Flush(); err != nil {
			upstreamClosed <- err
			return
		}
		_, err = rw.ReadByte()
		upstreamClosed <- err
	}))
	t.Cleanup(upstream.Close)
	target, err := url.Parse(upstream.URL)
	if err != nil {
		t.Fatal(err)
	}
	g, err := New(WithUpstream("gateway.example.test", Upstream{
		Target: target,
		Ready:  func(context.Context) error { return nil },
	}))
	if err != nil {
		t.Fatal(err)
	}
	proxy := httptest.NewServer(g.Handler())
	t.Cleanup(proxy.Close)
	clientConn, err := net.DialTimeout("tcp", strings.TrimPrefix(proxy.URL, "http://"), 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { clientConn.Close() })
	if err := clientConn.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatal(err)
	}
	if _, err := io.WriteString(clientConn, "GET /socket HTTP/1.1\r\nHost: gateway.example.test\r\nConnection: Upgrade\r\nUpgrade: test-proto\r\n\r\n"); err != nil {
		t.Fatal(err)
	}
	reader := bufio.NewReader(clientConn)
	response, err := http.ReadResponse(reader, &http.Request{Method: http.MethodGet})
	if err != nil {
		t.Fatal(err)
	}
	if response.StatusCode != http.StatusSwitchingProtocols {
		t.Fatalf("got upgrade status %d, want %d", response.StatusCode, http.StatusSwitchingProtocols)
	}
	if got := response.Header.Get("Upgrade"); !strings.EqualFold(got, "test-proto") {
		t.Fatalf("got Upgrade header %q, want %q", got, "test-proto")
	}
	if _, err := io.WriteString(clientConn, "ping"); err != nil {
		t.Fatal(err)
	}
	got := make([]byte, 4)
	if _, err := io.ReadFull(reader, got); err != nil {
		t.Fatal(err)
	}
	if string(got) != "pong" {
		t.Fatalf("got upgraded response %q, want %q", got, "pong")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := g.Shutdown(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("got Shutdown error %v, want %v", err, context.Canceled)
	}
	if err := clientConn.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatal(err)
	}
	if _, err := reader.ReadByte(); err == nil {
		t.Fatal("client upgraded connection remained open after canceled shutdown")
	} else if timeout, ok := err.(net.Error); ok && timeout.Timeout() {
		t.Fatalf("client upgraded connection timed out instead of closing: %v", err)
	}
	select {
	case err := <-upstreamClosed:
		if err == nil {
			t.Fatal("upstream upgraded connection closed without a read error")
		}
		if timeout, ok := err.(net.Error); ok && timeout.Timeout() {
			t.Fatalf("upstream upgraded connection timed out instead of closing: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("upstream upgraded connection remained open after canceled shutdown")
	}
}
