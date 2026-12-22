//go:build !js || !wasm

package tunnel_test

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/monstercameron/GoWebFrameWerks/rpc/grpcws"
	"github.com/monstercameron/GoWebFrameWire/identity"
	"github.com/monstercameron/GoWebFrameWire/tunnel"
	wire "github.com/monstercameron/GoWebFrameWire/wire"
)

const (
	timeoutUnary  = "/test.Service/Unary"  // answers nothing until canceled
	timeoutLimit  = "/test.Service/Limit"  // like Tick, with a call timeout
	timeoutTick   = "/test.Service/Tick"   // sends every 50ms
	timeoutSilent = "/test.Service/Silent" // sends once, then nothing
	timeoutEcho   = "/test.Service/Echo"   // returns the request
)

type timeoutFixture struct {
	ctx      context.Context
	client   *grpcws.Client
	canceled chan string
	deadline chan time.Duration
	closed   chan struct{} // one value when the bridge releases the socket
}

func newTimeoutFixture(t *testing.T, extended bool, limits tunnel.Config) *timeoutFixture {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	t.Cleanup(cancel)
	f := &timeoutFixture{ctx: ctx, canceled: make(chan string, 16), deadline: make(chan time.Duration, 16), closed: make(chan struct{}, 1)}
	backend := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		send := func() {
			_, _ = w.Write([]byte{0, 0, 0, 0, 1, 'm'})
			w.(http.Flusher).Flush()
		}
		if r.URL.Path != timeoutUnary {
			w.Header().Set("Content-Type", "application/grpc")
			w.Header().Add("Trailer", "Grpc-Status")
		}
		switch r.URL.Path {
		case timeoutEcho:
			send()
			w.Header().Set("Grpc-Status", "0")
			return
		case timeoutSilent:
			send()
		case timeoutTick, timeoutLimit:
			ticker := time.NewTicker(50 * time.Millisecond)
			defer ticker.Stop()
			for r.Context().Err() == nil {
				send()
				select {
				case <-ticker.C:
				case <-r.Context().Done():
				}
			}
		}
		<-r.Context().Done()
		f.canceled <- r.URL.Path
	}))
	backend.EnableHTTP2 = true
	backend.StartTLS()
	t.Cleanup(backend.Close)
	roots := x509.NewCertPool()
	roots.AddCert(backend.Certificate())
	limits.Routes = map[string]string{}
	for _, method := range []string{timeoutUnary, timeoutLimit, timeoutTick, timeoutSilent, timeoutEcho} {
		limits.Routes[method] = backend.URL
	}
	limits.TLSConfig = &tls.Config{RootCAs: roots}
	limits.Authorize = func(context.Context, identity.Principal, string, grpcws.Metadata) identity.Outcome {
		return identity.Allow()
	}
	limits.Delegate = func(_ context.Context, _ identity.Principal, _ string, deadline time.Time) (string, error) {
		f.deadline <- time.Until(deadline)
		return "delegated", nil
	}
	bridge, err := tunnel.New(limits)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = bridge.Drain(context.Background()) })
	server, err := wire.New(wire.WithAuthenticator("wire-test", testAuthenticator{}))
	if err != nil {
		t.Fatal(err)
	}
	wrapped := server.Wrap(bridge)
	front := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.Header.Set("Authorization", "Bearer synthetic")
		wrapped.ServeHTTP(w, r)
		f.closed <- struct{}{}
	}))
	// Pings run throughout, so no test can pass by counting them as use.
	options := []grpcws.ClientOption{grpcws.WithPingInterval(20 * time.Millisecond)}
	if extended {
		front.EnableHTTP2 = true
		front.Config.HTTP2 = &http.HTTP2Config{EnableConnectProtocol: true}
		front.StartTLS()
		t.Setenv("GODEBUG", "http2xconnect=1,x509usefallbackroots=1")
		trustTestServers(front.Certificate())
		options = append(options, grpcws.WithExtendedConnect(true))
	} else {
		front.Start()
	}
	t.Cleanup(front.Close)
	options = append(options, grpcws.WithOrigin(front.URL))
	f.client, err = grpcws.Dial(ctx, "ws"+strings.TrimPrefix(front.URL, "http"), options...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = f.client.Close() })
	return f
}

func (f *timeoutFixture) open(t *testing.T, method string) *grpcws.ServerStream[string] {
	t.Helper()
	stream, err := grpcws.OpenServerStream(f.ctx, f.client, method, "go", grpcws.StringCodec{}, grpcws.StringCodec{})
	if err != nil {
		t.Fatal(err)
	}
	return stream
}

// drain reads stream until it ends.
func drain(stream *grpcws.ServerStream[string]) (messages int, err error) {
	for {
		if _, err := stream.Recv(); err != nil {
			return messages, err
		}
		messages++
	}
}

func (f *timeoutFixture) echo() error {
	stream, err := grpcws.OpenServerStream(f.ctx, f.client, timeoutEcho, "go", grpcws.StringCodec{}, grpcws.StringCodec{})
	if err != nil {
		return err
	}
	_, err = stream.Recv()
	return err
}

func wantLimit(t *testing.T, err error, message string) {
	t.Helper()
	if st, ok := grpcws.FromError(err); !ok || st.Code != grpcws.DeadlineExceeded || !strings.Contains(st.Message, message) {
		t.Fatalf("call ended with %v, want DeadlineExceeded %q", err, message)
	}
}

func (f *timeoutFixture) wantCanceled(t *testing.T, method string) {
	t.Helper()
	select {
	case got := <-f.canceled:
		if got != method {
			t.Fatalf("upstream canceled %s, want %s", got, method)
		}
	case <-f.ctx.Done():
		t.Fatalf("upstream call to %s was not canceled", method)
	}
}

func TestCallTimeoutBoundsOnlyItsMethod(t *testing.T) {
	const limit = 300 * time.Millisecond
	f := newTimeoutFixture(t, false, tunnel.Config{CallTimeouts: map[string]time.Duration{timeoutUnary: limit, timeoutLimit: limit}})
	free := f.open(t, timeoutTick)
	if _, err := free.Recv(); err != nil {
		t.Fatal(err)
	}
	if got := <-f.deadline; got < 5*time.Second {
		t.Fatalf("delegation deadline without a call timeout = %s, want the caller's 20s", got)
	}
	for _, method := range []string{timeoutUnary, timeoutLimit} {
		started := time.Now()
		messages, err := drain(f.open(t, method))
		wantLimit(t, err, "call deadline exceeded")
		if took := time.Since(started); took < limit {
			t.Fatalf("%s ended after %s, before its %s limit", method, took, limit)
		}
		if got := <-f.deadline; got > limit {
			t.Fatalf("delegation deadline = %s, want at most %s", got, limit)
		}
		if method == timeoutLimit && messages == 0 {
			t.Fatal("a call that was streaming delivered nothing before its limit")
		}
		f.wantCanceled(t, method)
	}
	if _, err := free.Recv(); err != nil {
		t.Fatalf("call without a timeout: %v", err)
	}
}

func TestCallerDeadlineShortensCallTimeout(t *testing.T) {
	f := newTimeoutFixture(t, false, tunnel.Config{CallTimeouts: map[string]time.Duration{timeoutUnary: 10 * time.Second}})
	ctx, cancel := context.WithTimeout(f.ctx, 200*time.Millisecond)
	defer cancel()
	stream, err := grpcws.OpenServerStream(ctx, f.client, timeoutUnary, "go", grpcws.StringCodec{}, grpcws.StringCodec{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := stream.Recv(); err == nil {
		t.Fatal("call outlived the caller's deadline")
	}
	if got := <-f.deadline; got > 200*time.Millisecond {
		t.Fatalf("delegation deadline = %s, want the caller's 200ms", got)
	}
	f.wantCanceled(t, timeoutUnary)
}

func TestStreamIdleTimeoutEndsOnlyQuietStreams(t *testing.T) {
	const idle = 500 * time.Millisecond
	f := newTimeoutFixture(t, false, tunnel.Config{StreamIdleTimeout: idle})
	busy, quiet := f.open(t, timeoutTick), f.open(t, timeoutSilent)
	started := time.Now()
	messages, err := drain(quiet)
	wantLimit(t, err, "stream idle timeout")
	if messages != 1 || time.Since(started) < idle/2 {
		t.Fatalf("quiet stream ended after %d messages and %s", messages, time.Since(started))
	}
	f.wantCanceled(t, timeoutSilent)
	for deadline := time.Now().Add(3 * idle); time.Now().Before(deadline); {
		if _, err := busy.Recv(); err != nil {
			t.Fatalf("active stream ended: %v", err)
		}
	}
}

func TestSocketIdleTimeoutCountsCallsNotPings(t *testing.T) {
	for name, extended := range map[string]bool{"upgrade": false, "extended CONNECT": true} {
		t.Run(name, func(t *testing.T) {
			const idle = 400 * time.Millisecond
			f := newTimeoutFixture(t, extended, tunnel.Config{SocketIdleTimeout: idle})
			// An open call holds the socket, even with no traffic.
			held, release := context.WithCancel(f.ctx)
			defer release()
			stream, err := grpcws.OpenServerStream(held, f.client, timeoutSilent, "go", grpcws.StringCodec{}, grpcws.StringCodec{})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := stream.Recv(); err != nil {
				t.Fatal(err)
			}
			time.Sleep(3 * idle)
			if err := f.echo(); err != nil {
				t.Fatalf("socket with an open call was closed: %v", err)
			}
			release()
			f.wantCanceled(t, timeoutSilent)
			// Calls to an unrouted method are refused before admission. They must
			// not unbalance the count of open calls.
			unrouted, err := grpcws.OpenServerStream(f.ctx, f.client, "/test.Service/Unrouted", "go", grpcws.StringCodec{}, grpcws.StringCodec{})
			if err == nil {
				_, err = unrouted.Recv()
			}
			if st, ok := grpcws.FromError(err); !ok || st.Code != grpcws.Unimplemented {
				t.Fatalf("unrouted call = %v, want Unimplemented", err)
			}
			// Each finished call restarts the idle period.
			for range 4 {
				time.Sleep(idle / 2)
				if err := f.echo(); err != nil {
					t.Fatalf("socket in use was closed: %v", err)
				}
			}
			select {
			case <-f.closed:
				t.Fatal("socket was released before its idle timeout")
			default:
			}
			select {
			case <-f.closed:
			case <-time.After(10 * idle):
				t.Fatal("socket without an open call outlived the idle timeout")
			}
			if err := f.echo(); err == nil {
				t.Fatal("call succeeded on a closed socket")
			}
		})
	}
}

func TestNewRejectsInvalidTimeouts(t *testing.T) {
	const method = "/test.Service/Call"
	for name, cfg := range map[string]tunnel.Config{
		"unrouted method":      {CallTimeouts: map[string]time.Duration{"/test.Service/Other": time.Second}},
		"zero call timeout":    {CallTimeouts: map[string]time.Duration{method: 0}},
		"negative stream idle": {StreamIdleTimeout: -1},
		"negative socket idle": {SocketIdleTimeout: -1},
	} {
		t.Run(name, func(t *testing.T) {
			cfg.Routes = map[string]string{method: "https://service.example"}
			cfg.Authorize = func(context.Context, identity.Principal, string, grpcws.Metadata) identity.Outcome {
				return identity.Allow()
			}
			cfg.Delegate = func(context.Context, identity.Principal, string, time.Time) (string, error) { return "token", nil }
			if _, err := tunnel.New(cfg); err == nil {
				t.Fatal("New accepted invalid timeouts")
			}
		})
	}
}
