//go:build !js || !wasm

package socket_test

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/coder/websocket"
	wire "github.com/monstercameron/GoWebFrameWire"
	"github.com/monstercameron/GoWebFrameWire/identity"
	"github.com/monstercameron/GoWebFrameWire/socket"
)

type authenticator struct{}

func (authenticator) Authenticate(_ context.Context, _ identity.Credential, audience string) (identity.Principal, identity.Outcome) {
	return identity.Principal{Subject: "user", Issuer: "test", Audience: audience, ExpiresAt: time.Now().Add(time.Minute)}, identity.Allow()
}

func TestApplicationSocketIsIndependentAndBounded(t *testing.T) {
	finished := make(chan struct{})
	app, err := socket.Handler(socket.Config{Protocols: []string{"app.v1"}, MaxMessageBytes: 64, MaxConnections: 4, Handler: func(ctx context.Context, conn *websocket.Conn) {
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
	s, err := wire.New(wire.WithAuthenticator("test", authenticator{}))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Shutdown(context.Background())
	mux := http.NewServeMux()
	mux.Handle("/app", app)
	mux.HandleFunc("/_fw/grpc-ws", func(w http.ResponseWriter, _ *http.Request) { http.Error(w, "RPC route", http.StatusTeapot) })
	server := httptest.NewServer(s.Wrap(mux))
	defer server.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	conn, _, err := websocket.Dial(ctx, "ws"+server.URL[4:]+"/app", &websocket.DialOptions{HTTPHeader: http.Header{"Authorization": []string{"Bearer test"}, "Origin": []string{server.URL}}, Subprotocols: []string{"app.v1"}})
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
	// A request to the reserved tunnel path remains independently routed while
	// this application socket stays open.
	resp, err := http.Get(server.URL + "/_fw/grpc-ws")
	if err != nil {
		t.Fatal(err)
	}
	b, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusTeapot || string(b) == "" {
		t.Fatalf("RPC route response = %d %q", resp.StatusCode, b)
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
	app, err := socket.Handler(socket.Config{Protocols: []string{"app.v1"}, MaxMessageBytes: 8, MaxConnections: 2, Handler: func(context.Context, *websocket.Conn) {}})
	if err != nil {
		t.Fatal(err)
	}
	s, err := wire.New(wire.WithAuthenticator("test", authenticator{}))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Shutdown(context.Background())
	server := httptest.NewServer(s.Wrap(app))
	defer server.Close()
	for _, tc := range []struct{ name, origin, protocol string }{{"origin", "http://other.test", "app.v1"}, {"protocol", server.URL, "grpc-ws.v1"}} {
		t.Run(tc.name, func(t *testing.T) {
			req, err := http.NewRequest(http.MethodGet, server.URL, nil)
			if err != nil {
				t.Fatal(err)
			}
			req.Header.Set("Authorization", "Bearer test")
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
	app, err := socket.Handler(socket.Config{Protocols: []string{"app.v1"}, MaxMessageBytes: 8, MaxConnections: 1, Handler: func(ctx context.Context, conn *websocket.Conn) {
		started <- struct{}{}
		_, _, _ = conn.Read(ctx)
		ended <- struct{}{}
	}})
	if err != nil {
		t.Fatal(err)
	}
	s, err := wire.New(wire.WithAuthenticator("test", authenticator{}))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Shutdown(context.Background())
	server := httptest.NewServer(s.Wrap(app))
	defer server.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	options := &websocket.DialOptions{HTTPHeader: http.Header{"Authorization": []string{"Bearer test"}, "Origin": []string{server.URL}}, Subprotocols: []string{"app.v1"}}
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
	third, _, err := websocket.Dial(ctx, "ws"+server.URL[4:], options)
	if err != nil {
		t.Fatalf("connection after cleanup: %v", err)
	}
	third.CloseNow()
}

func TestApplicationSocketClosesOversizedMessage(t *testing.T) {
	readErrors := make(chan error, 1)
	app, err := socket.Handler(socket.Config{Protocols: []string{"app.v1"}, MaxMessageBytes: 4, MaxConnections: 1, Handler: func(ctx context.Context, conn *websocket.Conn) {
		_, _, err := conn.Read(ctx)
		readErrors <- err
	}})
	if err != nil {
		t.Fatal(err)
	}
	s, err := wire.New(wire.WithAuthenticator("test", authenticator{}))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Shutdown(context.Background())
	server := httptest.NewServer(s.Wrap(app))
	defer server.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	conn, _, err := websocket.Dial(ctx, "ws"+server.URL[4:], &websocket.DialOptions{HTTPHeader: http.Header{"Authorization": []string{"Bearer test"}, "Origin": []string{server.URL}}, Subprotocols: []string{"app.v1"}})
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
