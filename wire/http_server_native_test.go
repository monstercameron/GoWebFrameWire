//go:build !js || !wasm

package wire_test

import (
	"bufio"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	wire "github.com/monstercameron/GoWebFrameWire/wire"
)

func TestNewHTTPServerDefaultsAndTimeoutOverrides(t *testing.T) {
	server, err := wire.NewHTTPServer(":8080", http.NotFoundHandler())
	if err != nil {
		t.Fatal(err)
	}
	if server.Addr != ":8080" || server.ReadHeaderTimeout != 10*time.Second || server.ReadTimeout != 60*time.Second || server.WriteTimeout != 0 || server.IdleTimeout != 90*time.Second || server.MaxHeaderBytes != 1<<20 {
		t.Fatalf("server defaults = %+v", server)
	}
	want := wire.HTTPServerTimeouts{ReadHeaderTimeout: 25 * time.Millisecond, ReadTimeout: 0, WriteTimeout: 0, IdleTimeout: 0}
	if err := wire.ConfigureHTTPServerTimeouts(server, want); err != nil {
		t.Fatal(err)
	}
	if server.ReadHeaderTimeout != want.ReadHeaderTimeout || server.ReadTimeout != 0 || server.WriteTimeout != 0 || server.IdleTimeout != 0 {
		t.Fatalf("server overrides = %+v", server)
	}
	if _, err := wire.NewHTTPServer(":8080", nil); err == nil {
		t.Fatal("nil handler accepted")
	}
	if err := wire.ConfigureHTTPServerTimeouts(server, wire.HTTPServerTimeouts{}); err == nil {
		t.Fatal("zero header timeout accepted")
	}
}

func TestHTTPServerCutsOffSlowHeaders(t *testing.T) {
	server, err := wire.NewHTTPServer("127.0.0.1:0", http.NotFoundHandler())
	if err != nil {
		t.Fatal(err)
	}
	if err := wire.ConfigureHTTPServerTimeouts(server, wire.HTTPServerTimeouts{ReadHeaderTimeout: 50 * time.Millisecond, ReadTimeout: time.Second, IdleTimeout: time.Second}); err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp", server.Addr)
	if err != nil {
		t.Fatal(err)
	}
	serveDone := make(chan error, 1)
	go func() { serveDone <- server.Serve(listener) }()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = server.Shutdown(ctx)
		select {
		case <-serveDone:
		case <-ctx.Done():
			t.Error("HTTP server did not stop")
		}
	})
	conn, err := net.DialTimeout("tcp", listener.Addr().String(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if _, err := conn.Write([]byte("GET / HTTP/1.1\r\nHost:")); err != nil {
		t.Fatal(err)
	}
	_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	line, err := bufio.NewReader(conn).ReadString('\n')
	if err == nil && !strings.Contains(line, "408") || err != nil && !errors.Is(err, io.EOF) && !strings.Contains(err.Error(), "closed") && !strings.Contains(err.Error(), "reset") {
		t.Fatalf("slow header connection remained open: line=%q err=%v", line, err)
	}
}
