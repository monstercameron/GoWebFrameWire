//go:build !js || !wasm

package socket_test

import (
	"bufio"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/monstercameron/GoWebFrameWerks/rpc/grpcws"
	"github.com/monstercameron/GoWebFrameWire/socket"
)

func principalExpiry(r *http.Request) (time.Time, bool) {
	return time.Now().Add(time.Minute), r.Header.Get("Authorization") == "Bearer verified-test-credential"
}

func validSession(_ context.Context, r *http.Request) bool {
	return r.Header.Get("Authorization") == "Bearer verified-test-credential"
}

func TestApplicationSocketIsIndependentAndBounded(t *testing.T) {
	finished := make(chan struct{})
	app, err := socket.Handler(socket.Config{Protocols: []string{"app.v1"}, MaxMessageBytes: 64, MaxConnections: 4, PrincipalExpiry: principalExpiry, SessionValid: validSession, SessionInterval: 10 * time.Millisecond, Handler: func(ctx context.Context, conn socket.Conn) {
		defer close(finished)
		for range 2 {
			kind, message, err := conn.Read(ctx)
			if err != nil {
				t.Errorf("application socket read: %v", err)
				return
			}
			if err := conn.Write(ctx, kind, append([]byte("app:"), message...)); err != nil {
				t.Errorf("application socket write: %v", err)
				return
			}
		}
	}})
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	mux.Handle("/app", app)
	rpcServer := grpcws.NewServer()
	grpcws.RegisterUnary(rpcServer, "/socket.Mixed/Read", grpcws.StringCodec{}, grpcws.StringCodec{}, func(_ context.Context, value string) (string, error) {
		return "rpc:" + value, nil
	})
	mux.Handle("/_fw/grpc-ws", rpcServer)
	server := httptest.NewServer(mux)
	defer server.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	conn, _, err := websocket.Dial(ctx, "ws"+server.URL[4:]+"/app", &websocket.DialOptions{HTTPHeader: http.Header{"Authorization": []string{"Bearer verified-test-credential"}, "Origin": []string{server.URL}}, Subprotocols: []string{"app.v1"}})
	if err != nil {
		t.Fatal(err)
	}
	defer conn.CloseNow()
	if conn.Subprotocol() != "app.v1" {
		t.Fatalf("subprotocol = %q", conn.Subprotocol())
	}
	if err := conn.Write(ctx, websocket.MessageText, []byte("hello")); err != nil {
		t.Fatal(err)
	}
	_, got, err := conn.Read(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != "app:hello" {
		t.Fatalf("message = %q", got)
	}
	// A real RPC tunnel call runs while the ordinary application socket stays open.
	rpcConn, err := grpcws.Dial(ctx, "ws"+server.URL[4:]+"/_fw/grpc-ws", grpcws.WithOrigin(server.URL))
	if err != nil {
		t.Fatal(err)
	}
	gotRPC, err := grpcws.Unary(ctx, rpcConn, "/socket.Mixed/Read", "hello", grpcws.StringCodec{}, grpcws.StringCodec{})
	if err != nil || gotRPC != "rpc:hello" {
		t.Fatalf("RPC call while app socket open = (%q, %v)", gotRPC, err)
	}
	if err := rpcConn.Close(); err != nil {
		t.Fatal(err)
	}
	if err := conn.Write(ctx, websocket.MessageText, []byte("again")); err != nil {
		t.Fatal(err)
	}
	_, got, err = conn.Read(ctx)
	if err != nil || string(got) != "app:again" {
		t.Fatalf("application socket after RPC request = (%q, %v)", got, err)
	}
	select {
	case <-finished:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}

func TestApplicationSocketRejectsWrongOriginAndProtocol(t *testing.T) {
	app, err := socket.Handler(socket.Config{Protocols: []string{"app.v1"}, MaxMessageBytes: 8, MaxConnections: 2, PrincipalExpiry: principalExpiry, SessionValid: validSession, SessionInterval: 10 * time.Millisecond, Handler: func(context.Context, socket.Conn) {}})
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(app)
	defer server.Close()
	for _, tc := range []struct{ name, origin, protocol string }{{"origin", "http://other.test", "app.v1"}, {"protocol", server.URL, "grpc-ws.v1"}} {
		t.Run(tc.name, func(t *testing.T) {
			req, err := http.NewRequest(http.MethodGet, server.URL, nil)
			if err != nil {
				t.Fatal(err)
			}
			req.Header.Set("Authorization", "Bearer verified-test-credential")
			req.Header.Set("Origin", tc.origin)
			req.Header.Set("Connection", "Upgrade")
			req.Header.Set("Upgrade", "websocket")
			req.Header.Set("Sec-WebSocket-Version", "13")
			req.Header.Set("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ==")
			req.Header.Set("Sec-WebSocket-Protocol", tc.protocol)
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			defer resp.Body.Close()
			if resp.StatusCode < 400 || resp.StatusCode >= 500 {
				t.Fatalf("status = %d, want client refusal", resp.StatusCode)
			}
		})
	}
}

func TestApplicationSocketConnectionLimit(t *testing.T) {
	started := make(chan struct{}, 2)
	ended := make(chan struct{}, 2)
	app, err := socket.Handler(socket.Config{Protocols: []string{"app.v1"}, MaxMessageBytes: 8, MaxConnections: 1, PrincipalExpiry: principalExpiry, SessionValid: validSession, SessionInterval: 10 * time.Millisecond, Handler: func(ctx context.Context, conn socket.Conn) {
		started <- struct{}{}
		_, _, _ = conn.Read(ctx)
		ended <- struct{}{}
	}})
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(app)
	defer server.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	options := &websocket.DialOptions{HTTPHeader: http.Header{"Authorization": []string{"Bearer verified-test-credential"}, "Origin": []string{server.URL}}, Subprotocols: []string{"app.v1"}}
	first, _, err := websocket.Dial(ctx, "ws"+server.URL[4:], options)
	if err != nil {
		t.Fatal(err)
	}
	defer first.CloseNow()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	second, response, err := websocket.Dial(ctx, "ws"+server.URL[4:], options)
	if second != nil {
		second.CloseNow()
	}
	if err == nil || response == nil || response.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("second dial = (response %v, error %v), want 503 capacity refusal", response, err)
	}
	if err := first.CloseNow(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-ended:
	case <-ctx.Done():
		t.Fatal("disconnect did not release the application socket")
	}
}

func TestApplicationSocketClosesOversizedMessage(t *testing.T) {
	readErrors := make(chan error, 1)
	app, err := socket.Handler(socket.Config{Protocols: []string{"app.v1"}, MaxMessageBytes: 4, MaxConnections: 1, PrincipalExpiry: principalExpiry, SessionValid: validSession, SessionInterval: 10 * time.Millisecond, Handler: func(ctx context.Context, conn socket.Conn) {
		_, _, err := conn.Read(ctx)
		readErrors <- err
	}})
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(app)
	defer server.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	conn, _, err := websocket.Dial(ctx, "ws"+server.URL[4:], &websocket.DialOptions{HTTPHeader: http.Header{"Authorization": []string{"Bearer verified-test-credential"}, "Origin": []string{server.URL}}, Subprotocols: []string{"app.v1"}})
	if err != nil {
		t.Fatal(err)
	}
	defer conn.CloseNow()
	if err := conn.Write(ctx, websocket.MessageBinary, []byte("12345")); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-readErrors:
		if err == nil {
			t.Fatal("oversized message was accepted")
		}
	case <-ctx.Done():
		t.Fatal("oversized message did not terminate the socket")
	}
}

func TestIdleSessionRevocationClosesSocket(t *testing.T) {
	var revoked atomic.Bool
	ended := make(chan struct{})
	app, err := socket.Handler(socket.Config{
		Protocols: []string{"app.v1"}, MaxMessageBytes: 64, MaxConnections: 1,
		PrincipalExpiry: principalExpiry,
		SessionValid: func(ctx context.Context, r *http.Request) bool {
			return !revoked.Load() && validSession(ctx, r)
		},
		SessionInterval: 10 * time.Millisecond,
		Handler: func(ctx context.Context, conn socket.Conn) {
			_, _, _ = conn.Read(ctx)
			close(ended)
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(app)
	defer server.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	conn, _, err := websocket.Dial(ctx, "ws"+server.URL[4:], &websocket.DialOptions{HTTPHeader: http.Header{"Authorization": []string{"Bearer verified-test-credential"}, "Origin": []string{server.URL}}, Subprotocols: []string{"app.v1"}})
	if err != nil {
		t.Fatal(err)
	}
	revoked.Store(true)
	select {
	case <-ended:
	case <-ctx.Done():
		t.Fatal("revoked idle session left the socket open")
	}
	conn.CloseNow()
}

func TestExtendedConnectOverHTTP2(t *testing.T) {
	app, err := socket.Handler(socket.Config{
		Protocols: []string{"app.v1"}, MaxMessageBytes: 64, MaxConnections: 1,
		PrincipalExpiry: principalExpiry, SessionValid: validSession, SessionInterval: time.Hour,
		Handler: func(ctx context.Context, conn socket.Conn) {
			kind, message, err := conn.Read(ctx)
			if err == nil {
				err = conn.Write(ctx, kind, append([]byte("h2:"), message...))
			}
			if err != nil && ctx.Err() == nil {
				t.Errorf("Extended CONNECT socket: %v", err)
			}
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewUnstartedServer(app)
	server.EnableHTTP2 = true
	server.Config.HTTP2 = &http.HTTP2Config{EnableConnectProtocol: true}
	// Host timeouts must not end a live socket before its session expires.
	server.Config.ReadTimeout = 200 * time.Millisecond
	server.Config.WriteTimeout = 200 * time.Millisecond
	server.StartTLS()
	defer server.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	pipeR, pipeW := io.Pipe()
	req, err := http.NewRequestWithContext(ctx, http.MethodConnect, server.URL, pipeR)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set(":protocol", "websocket")
	req.Header.Set("Origin", server.URL)
	req.Header.Set("Authorization", "Bearer verified-test-credential")
	req.Header.Set("Sec-WebSocket-Version", "13")
	req.Header.Set("Sec-WebSocket-Protocol", "app.v1")
	responseCh := make(chan *http.Response, 1)
	errCh := make(chan error, 1)
	go func() {
		response, err := server.Client().Do(req)
		if err != nil {
			errCh <- err
			return
		}
		responseCh <- response
	}()
	var response *http.Response
	select {
	case response = <-responseCh:
	case err := <-errCh:
		t.Fatal(err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	defer response.Body.Close()
	defer pipeW.Close()
	if response.StatusCode != http.StatusOK || response.ProtoMajor != 2 || response.Header.Get("Sec-WebSocket-Protocol") != "app.v1" {
		t.Fatalf("Extended CONNECT response = status %d, proto %s, subprotocol %q", response.StatusCode, response.Proto, response.Header.Get("Sec-WebSocket-Protocol"))
	}
	time.Sleep(500 * time.Millisecond)
	mask := [4]byte{1, 2, 3, 4}
	payload := []byte("hello")
	frame := []byte{0x81, 0x80 | byte(len(payload)), mask[0], mask[1], mask[2], mask[3]}
	for i, b := range payload {
		frame = append(frame, b^mask[i&3])
	}
	if _, err := pipeW.Write(frame); err != nil {
		t.Fatal(err)
	}
	reader := bufio.NewReader(response.Body)
	var head [2]byte
	if _, err := io.ReadFull(reader, head[:]); err != nil {
		t.Fatal(err)
	}
	if head[0] != 0x81 || head[1] >= 126 {
		t.Fatalf("unexpected server WebSocket frame header %x", head)
	}
	got := make([]byte, int(head[1]))
	if _, err := io.ReadFull(reader, got); err != nil {
		t.Fatal(err)
	}
	if string(got) != "h2:hello" {
		t.Fatalf("Extended CONNECT message = %q", got)
	}
}

func TestExtendedConnectSessionRevocationClosesSocket(t *testing.T) {
	var revoked atomic.Bool
	ended := make(chan struct{})
	app, err := socket.Handler(socket.Config{
		Protocols: []string{"app.v1"}, MaxMessageBytes: 64, MaxConnections: 1,
		PrincipalExpiry: principalExpiry,
		SessionValid: func(ctx context.Context, r *http.Request) bool {
			return !revoked.Load() && validSession(ctx, r)
		},
		SessionInterval: 10 * time.Millisecond,
		Handler: func(ctx context.Context, conn socket.Conn) {
			_, _, _ = conn.Read(ctx)
			close(ended)
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewUnstartedServer(app)
	server.EnableHTTP2 = true
	server.Config.HTTP2 = &http.HTTP2Config{EnableConnectProtocol: true}
	server.StartTLS()
	defer server.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	pipeR, pipeW := io.Pipe()
	defer pipeW.Close()
	req, err := http.NewRequestWithContext(ctx, http.MethodConnect, server.URL, pipeR)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set(":protocol", "websocket")
	req.Header.Set("Origin", server.URL)
	req.Header.Set("Authorization", "Bearer verified-test-credential")
	req.Header.Set("Sec-WebSocket-Version", "13")
	req.Header.Set("Sec-WebSocket-Protocol", "app.v1")
	responseCh := make(chan *http.Response, 1)
	errCh := make(chan error, 1)
	go func() {
		response, err := server.Client().Do(req)
		if err != nil {
			errCh <- err
			return
		}
		responseCh <- response
	}()
	var response *http.Response
	select {
	case response = <-responseCh:
	case err := <-errCh:
		t.Fatal(err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK || response.ProtoMajor != 2 {
		t.Fatalf("Extended CONNECT response = status %d, proto %s", response.StatusCode, response.Proto)
	}
	revoked.Store(true)
	select {
	case <-ended:
	case <-ctx.Done():
		t.Fatal("revoked idle HTTP/2 session left the socket open")
	}
}

func TestExtendedConnectRejectsWrongOriginAndCrossRouteProtocol(t *testing.T) {
	app, err := socket.Handler(socket.Config{
		Protocols: []string{"app.v1"}, MaxMessageBytes: 64, MaxConnections: 1,
		PrincipalExpiry: principalExpiry, SessionValid: validSession, SessionInterval: time.Hour,
		Handler: func(context.Context, socket.Conn) {},
	})
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewUnstartedServer(app)
	server.EnableHTTP2 = true
	server.Config.HTTP2 = &http.HTTP2Config{EnableConnectProtocol: true}
	server.StartTLS()
	defer server.Close()
	for _, tc := range []struct {
		name, origin, protocol string
	}{
		{name: "origin", origin: "https://other.test", protocol: "app.v1"},
		{name: "grpc tunnel protocol", origin: server.URL, protocol: "grpc-ws.v1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			pipeR, pipeW := io.Pipe()
			defer pipeW.Close()
			req, err := http.NewRequestWithContext(ctx, http.MethodConnect, server.URL, pipeR)
			if err != nil {
				t.Fatal(err)
			}
			req.Header.Set(":protocol", "websocket")
			req.Header.Set("Origin", tc.origin)
			req.Header.Set("Authorization", "Bearer verified-test-credential")
			req.Header.Set("Sec-WebSocket-Version", "13")
			req.Header.Set("Sec-WebSocket-Protocol", tc.protocol)
			response, err := server.Client().Do(req)
			if err != nil {
				t.Fatal(err)
			}
			defer response.Body.Close()
			if response.StatusCode < http.StatusBadRequest || response.StatusCode >= http.StatusInternalServerError || response.ProtoMajor != 2 {
				t.Fatalf("Extended CONNECT refusal = status %d over %s, want HTTP/2 client error", response.StatusCode, response.Proto)
			}
		})
	}
}
