//go:build !js || !wasm

package tunnel_test

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/monstercameron/GoWebFrameWerks/rpc/grpcws"
	"github.com/monstercameron/GoWebFrameWire/identity"
	"github.com/monstercameron/GoWebFrameWire/tunnel"
	wire "github.com/monstercameron/GoWebFrameWire/wire"
)

type testAuthenticator struct{}

type synchronizedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *synchronizedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *synchronizedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func (b *synchronizedBuffer) Bytes() []byte {
	b.mu.Lock()
	defer b.mu.Unlock()
	return bytes.Clone(b.buf.Bytes())
}

func (testAuthenticator) Authenticate(context.Context, identity.Credential, string) (identity.Principal, identity.Outcome) {
	return identity.Principal{
		Subject: "caller-1", Tenant: "tenant-1", Issuer: "test-issuer", Audience: "wire-test",
		GrantID: "grant-1", Revision: 1,
		ExpiresAt: time.Now().Add(time.Hour),
	}, identity.Allow()
}

func TestOpenAdmissionRoutesAndDelegatesOverOneConnection(t *testing.T) {
	var logs synchronizedBuffer
	var dials, requests atomic.Int32
	var gotAuth atomic.Value
	var gotMetadata atomic.Value
	var gotCookie atomic.Value
	var gotUntrusted atomic.Value
	backend := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.ProtoMajor != 2 {
			t.Errorf("expected HTTP/2 upstream, got %s", r.Proto)
		}
		requests.Add(1)
		gotAuth.Store(r.Header.Get("Authorization"))
		gotMetadata.Store(r.Header.Get("X-Request-Tag"))
		gotCookie.Store(r.Header.Get("Cookie"))
		gotUntrusted.Store(r.Header.Get("X-Untrusted-Key"))
		w.Header().Set("Content-Type", "application/grpc")
		w.Header().Add("Trailer", "Grpc-Status")
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("read upstream body: %v", err)
			return
		}
		_, _ = w.Write(body)
		w.Header().Set("Grpc-Status", "0")
	}))
	backend.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			dials.Add(1)
		}
	}
	backend.EnableHTTP2 = true
	backend.StartTLS()
	defer backend.Close()
	backendURL := backend.URL
	rootPool := x509.NewCertPool()
	rootPool.AddCert(backend.Certificate())

	var authorized atomic.Int32
	var delegated atomic.Int32
	handler, err := tunnel.New(tunnel.Config{
		Routes: map[string]string{
			"/test.Service/Allowed": backendURL,
			"/test.Service/Denied":  backendURL,
		},
		MetadataKeys: []string{"x-request-tag"},
		Logger:       slog.New(slog.NewJSONHandler(&logs, nil)),
		TLSConfig:    &tls.Config{RootCAs: rootPool},
		Authorize: func(_ context.Context, p identity.Principal, method string, md grpcws.Metadata) identity.Outcome {
			authorized.Add(1)
			if p.Subject != "caller-1" || md.Get("authorization") != nil {
				return identity.Unauthenticated()
			}
			if method == "/test.Service/Denied" {
				return identity.Deny("")
			}
			return identity.Allow()
		},
		Delegate: func(_ context.Context, p identity.Principal, method string, deadline time.Time) (string, error) {
			delegated.Add(1)
			if p.Subject != "caller-1" || method != "/test.Service/Allowed" || deadline.IsZero() {
				return "", errors.New("unexpected delegation request")
			}
			return "service-test-credential", nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	s, err := wire.New(wire.WithAuthenticator("wire-test", testAuthenticator{}))
	if err != nil {
		t.Fatal(err)
	}
	verified := s.Wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Keep the browser cookie present after Wire's auth extraction so this
		// test can assert it is stripped from the delegated service request.
		r.Header.Set("Cookie", "session=browser-cookie")
		handler.ServeHTTP(w, r)
	}))
	front := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// The synthetic ingress credential is the original browser bearer; it
		// must be replaced with the per-call service credential upstream.
		r.Header.Set("Authorization", "Bearer ingress-credential")
		verified.ServeHTTP(w, r)
	}))
	defer front.Close()
	client, err := grpcws.Dial(context.Background(), "ws"+strings.TrimPrefix(front.URL, "http"), grpcws.WithOrigin(front.URL))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = client.Close() }()

	method, err := grpcws.NewMethod("/test.Service/Allowed", grpcws.UnaryMode, grpcws.StringCodec{}, grpcws.StringCodec{})
	if err != nil {
		t.Fatal(err)
	}
	callCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	callCtx = grpcws.WithOutgoingMetadata(callCtx, grpcws.Pairs("x-request-tag", "tag-1"))
	denied, err := grpcws.NewMethod("/test.Service/Denied", grpcws.UnaryMode, grpcws.StringCodec{}, grpcws.StringCodec{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := grpcws.UnaryMethod(callCtx, client, denied, "no-dial"); err == nil {
		t.Fatal("denied call succeeded")
	}
	unknown, err := grpcws.NewMethod("/test.Service/Unknown", grpcws.UnaryMode, grpcws.StringCodec{}, grpcws.StringCodec{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := grpcws.UnaryMethod(callCtx, client, unknown, "no-dial"); err == nil {
		t.Fatal("unregistered call succeeded")
	}
	credentialCtx := grpcws.WithOutgoingMetadata(callCtx, grpcws.Pairs("authorization", "Bearer caller-token"))
	if _, err := grpcws.UnaryMethod(credentialCtx, client, method, "no-forward"); err == nil {
		t.Fatal("caller credential metadata was forwarded")
	}
	untrustedCtx := grpcws.WithOutgoingMetadata(callCtx, grpcws.Pairs("x-untrusted-key", "must-not-forward"))
	if _, err := grpcws.UnaryMethod(untrustedCtx, client, method, "no-forward"); err == nil {
		t.Fatal("untrusted metadata was forwarded")
	}
	for _, callerMethod := range []string{
		"https://attacker.example/test.Service/Allowed",
		"/test.Service/../../attacker",
	} {
		if _, err := grpcws.Unary(callCtx, client, callerMethod, "no-dial", grpcws.StringCodec{}, grpcws.StringCodec{}); err == nil {
			t.Errorf("caller-selected method %q succeeded", callerMethod)
		}
	}
	authorityCtx := grpcws.WithOutgoingMetadata(callCtx, grpcws.Pairs(":authority", "attacker.example"))
	if _, err := grpcws.UnaryMethod(authorityCtx, client, method, "no-dial"); err == nil {
		t.Fatal("caller-selected :authority was forwarded")
	}
	if got := dials.Load(); got != 0 {
		t.Fatalf("rejected calls opened %d backend connections", got)
	}
	got, err := grpcws.UnaryMethod(callCtx, client, method, "hello")
	if err != nil || got != "hello" {
		t.Fatalf("allowed call got (%q, %v), want (hello, nil)", got, err)
	}
	if auth := gotAuth.Load(); auth != "Bearer service-test-credential" {
		t.Fatalf("upstream Authorization got %v, want delegated service credential", auth)
	}
	if md := gotMetadata.Load(); md != "tag-1" {
		t.Fatalf("upstream x-request-tag got %v, want tag-1", md)
	}
	if cookie := gotCookie.Load(); cookie != "" {
		t.Fatalf("upstream Cookie got %v, want absent", cookie)
	}
	if md := gotUntrusted.Load(); md != "" {
		t.Fatalf("upstream x-untrusted-key got %v, want absent", md)
	}

	if got := requests.Load(); got != 1 {
		t.Fatalf("requests=%d, want one", got)
	}
	if got := dials.Load(); got != 1 {
		t.Fatalf("upstream dials got %d, want 1", got)
	}
	if got := authorized.Load(); got != 2 {
		t.Fatalf("authorizer calls got %d, want 2 (unknown route bypasses admission)", got)
	}
	if got := delegated.Load(); got != 1 {
		t.Fatalf("delegation calls got %d, want 1", got)
	}
	if got := logs.String(); strings.Contains(got, "caller-token") {
		t.Fatalf("per-call logs lack safe request/connection correlation or expose caller data: %s", got)
	}
	requestIDs, connectionIDs := make(map[string]bool), make(map[string]bool)
	for _, line := range bytes.Split(bytes.TrimSpace(logs.Bytes()), []byte("\n")) {
		var record struct {
			Message      string `json:"msg"`
			RequestID    string `json:"request_id"`
			ConnectionID string `json:"connection_id"`
		}
		if err := json.Unmarshal(line, &record); err != nil {
			t.Fatalf("decode tunnel log %q: %v", line, err)
		}
		if strings.HasPrefix(record.Message, "tunnel call") {
			requestIDs[record.RequestID] = true
			connectionIDs[record.ConnectionID] = true
		}
	}
	if len(requestIDs) != 1 || len(connectionIDs) != 1 {
		t.Fatalf("per-OPEN log IDs = requests %v, connections %v, want one shared ID of each on a socket", requestIDs, connectionIDs)
	}
	for id := range requestIDs {
		if !strings.HasPrefix(id, "req-") {
			t.Errorf("request ID = %q, want generated request ID", id)
		}
	}
	for id := range connectionIDs {
		if len(id) != 32 {
			t.Errorf("connection ID = %q, want 128-bit opaque ID", id)
		}
	}
}

type grantAuthenticator struct{}

func (grantAuthenticator) Authenticate(_ context.Context, credential identity.Credential, _ string) (identity.Principal, identity.Outcome) {
	grant := strings.TrimPrefix(credential.Header().Get("Authorization"), "Bearer ")
	if grant != "grant-a" && grant != "grant-b" && grant != "grant-short" {
		return identity.Principal{}, identity.Unauthenticated()
	}
	expiresAt := time.Now().Add(time.Hour)
	if grant == "grant-short" {
		expiresAt = time.Now().Add(time.Second)
	}
	return identity.Principal{
		Subject: grant, Tenant: "tenant-1", Issuer: "test-issuer", Audience: "wire-test",
		GrantID: grant, Revision: 1, ExpiresAt: expiresAt,
	}, identity.Allow()
}

func TestRevokeSessionClosesOnlyMatchingTunnel(t *testing.T) {
	waitStarted := make(chan struct{})
	waitCanceled := make(chan struct{})
	backend := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
			return
		}
		if r.URL.Path == "/test.Service/Wait" {
			w.Header().Set("Content-Type", "application/grpc")
			w.Header().Add("Trailer", "Grpc-Status")
			w.WriteHeader(http.StatusOK)
			if _, err := w.Write([]byte{0, 0, 0, 0, 7, 'p', 'e', 'n', 'd', 'i', 'n', 'g'}); err != nil {
				t.Error(err)
				return
			}
			w.(http.Flusher).Flush()
			close(waitStarted)
			<-r.Context().Done()
			close(waitCanceled)
			return
		}
		w.Header().Set("Content-Type", "application/grpc")
		w.Header().Add("Trailer", "Grpc-Status")
		_, _ = w.Write(body)
		w.Header().Set("Grpc-Status", "0")
	}))
	backend.EnableHTTP2 = true
	backend.StartTLS()
	t.Cleanup(backend.Close)
	roots := x509.NewCertPool()
	roots.AddCert(backend.Certificate())

	bridge, err := tunnel.New(tunnel.Config{
		Routes:    map[string]string{"/test.Service/Call": backend.URL, "/test.Service/Wait": backend.URL},
		TLSConfig: &tls.Config{RootCAs: roots},
		Authorize: func(context.Context, identity.Principal, string, grpcws.Metadata) identity.Outcome {
			return identity.Allow()
		},
		Delegate: func(context.Context, identity.Principal, string, time.Time) (string, error) { return "delegated", nil },
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = bridge.Drain(context.Background()) })
	server, err := wire.New(wire.WithAuthenticator("wire-test", grantAuthenticator{}))
	if err != nil {
		t.Fatal(err)
	}
	wrapped := server.Wrap(bridge)
	front := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		grant := strings.TrimPrefix(r.URL.Path, "/")
		r.URL.Path = "/_fw/grpc-ws"
		r.Header.Set("Authorization", "Bearer "+grant)
		wrapped.ServeHTTP(w, r)
	}))
	t.Cleanup(front.Close)
	newClient := func(path string) *grpcws.Client {
		t.Helper()
		client, err := grpcws.Dial(context.Background(), "ws"+strings.TrimPrefix(front.URL, "http")+path, grpcws.WithOrigin(front.URL))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = client.Close() })
		return client
	}
	grantA, grantB, grantShort := newClient("/grant-a"), newClient("/grant-b"), newClient("/grant-short")
	method, err := grpcws.NewMethod("/test.Service/Call", grpcws.UnaryMode, grpcws.StringCodec{}, grpcws.StringCodec{})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	call := func(client *grpcws.Client, value string) (string, error) {
		return grpcws.UnaryMethod(ctx, client, method, value)
	}
	if got, err := call(grantA, "a"); err != nil || got != "a" {
		t.Fatalf("grant A initial call = (%q, %v)", got, err)
	}
	if got, err := call(grantB, "b"); err != nil || got != "b" {
		t.Fatalf("grant B initial call = (%q, %v)", got, err)
	}
	secondPrincipal := grpcws.WithOutgoingMetadata(ctx, grpcws.Pairs("authorization", "Bearer grant-b"))
	if _, err := grpcws.UnaryMethod(secondPrincipal, grantA, method, "impersonate-b"); err == nil {
		t.Fatal("second principal credentials on grant A tunnel succeeded")
	}
	if got, err := call(grantA, "a-still-bound"); err != nil || got != "a-still-bound" {
		t.Fatalf("grant A call after rejected second identity = (%q, %v)", got, err)
	}
	if got, err := call(grantShort, "short"); err != nil || got != "short" {
		t.Fatalf("short grant initial call = (%q, %v)", got, err)
	}
	expiry := time.NewTimer(1100 * time.Millisecond)
	select {
	case <-expiry.C:
	case <-ctx.Done():
		t.Fatal("short grant expiry wait exceeded test deadline")
	}
	if _, err := call(grantShort, "after-expiry"); err == nil {
		t.Fatal("expired grant socket remained usable")
	}
	waitMethod, err := grpcws.NewMethod("/test.Service/Wait", grpcws.UnaryMode, grpcws.StringCodec{}, grpcws.StringCodec{})
	if err != nil {
		t.Fatal(err)
	}
	waitResult := make(chan error, 1)
	go func() {
		_, err := grpcws.UnaryMethod(ctx, grantA, waitMethod, "wait")
		waitResult <- err
	}()
	select {
	case <-waitStarted:
	case <-ctx.Done():
		t.Fatal("upstream wait call did not start")
	}
	bridge.RevokeSession("grant-a", 1)
	select {
	case err := <-waitResult:
		if err == nil {
			t.Fatal("revoked in-flight call succeeded")
		}
	case <-ctx.Done():
		t.Fatal("revocation did not stop the in-flight call")
	}
	select {
	case <-waitCanceled:
	case <-ctx.Done():
		t.Fatal("revocation did not cancel the upstream request")
	}
	if _, err := call(grantA, "after-revoke"); err == nil {
		t.Fatal("revoked grant A socket remained usable")
	}
	if got, err := call(grantB, "still-active"); err != nil || got != "still-active" {
		t.Fatalf("unrelated grant B call = (%q, %v), want success", got, err)
	}
}

var trustTestServersOnce sync.Once

// trustTestServers installs cert as the process fallback root. grpcws.Dial has
// no TLS option, and x509.SetFallbackRoots panics when called twice, as it is
// under -count. Every httptest TLS server presents the same certificate.
func trustTestServers(cert *x509.Certificate) {
	trustTestServersOnce.Do(func() {
		roots := x509.NewCertPool()
		roots.AddCert(cert)
		x509.SetFallbackRoots(roots)
	})
}

func TestRevokeSessionClosesOnlyMatchingExtendedConnectTunnel(t *testing.T) {
	waitStarted := make(chan struct{}, 2)
	waitCanceled := make(chan struct{}, 2)
	backend := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/test.Service/Wait" {
			w.Header().Set("Content-Type", "application/grpc")
			w.Header().Add("Trailer", "Grpc-Status")
			w.WriteHeader(http.StatusOK)
			if _, err := w.Write([]byte{0, 0, 0, 0, 7, 'p', 'e', 'n', 'd', 'i', 'n', 'g'}); err != nil {
				t.Error(err)
				return
			}
			w.(http.Flusher).Flush()
			waitStarted <- struct{}{}
			<-r.Context().Done()
			waitCanceled <- struct{}{}
			return
		}
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
			return
		}
		w.Header().Set("Content-Type", "application/grpc")
		w.Header().Add("Trailer", "Grpc-Status")
		if _, err := w.Write(body); err != nil {
			t.Error(err)
			return
		}
		w.Header().Set("Grpc-Status", "0")
	}))
	backend.EnableHTTP2 = true
	backend.StartTLS()
	t.Cleanup(backend.Close)
	roots := x509.NewCertPool()
	roots.AddCert(backend.Certificate())
	bridge, err := tunnel.New(tunnel.Config{
		Routes:    map[string]string{"/test.Service/Call": backend.URL, "/test.Service/Wait": backend.URL},
		TLSConfig: &tls.Config{RootCAs: roots},
		Authorize: func(context.Context, identity.Principal, string, grpcws.Metadata) identity.Outcome {
			return identity.Allow()
		},
		Delegate: func(context.Context, identity.Principal, string, time.Time) (string, error) { return "delegated", nil },
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = bridge.Drain(context.Background()) })
	server, err := wire.New(wire.WithAuthenticator("wire-test", grantAuthenticator{}))
	if err != nil {
		t.Fatal(err)
	}
	wrapped := server.Wrap(bridge)
	front := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		grant := strings.TrimPrefix(r.URL.Path, "/")
		r.URL.Path = "/_fw/grpc-ws"
		r.Header.Set("Authorization", "Bearer "+grant)
		wrapped.ServeHTTP(w, r)
	}))
	front.EnableHTTP2 = true
	front.Config.HTTP2 = &http.HTTP2Config{EnableConnectProtocol: true}
	// Host timeouts must not end a live tunnel before its session expires.
	front.Config.ReadTimeout = time.Second
	front.Config.WriteTimeout = time.Second
	front.StartTLS()
	t.Cleanup(front.Close)
	t.Setenv("GODEBUG", "http2xconnect=1,x509usefallbackroots=1")
	trustTestServers(front.Certificate())
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	newClient := func(grant string) *grpcws.Client {
		t.Helper()
		client, err := grpcws.Dial(ctx, "wss"+strings.TrimPrefix(front.URL, "https")+"/"+grant,
			grpcws.WithOrigin(front.URL), grpcws.WithExtendedConnect(true))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = client.Close() })
		return client
	}
	grantA, grantB := newClient("grant-a"), newClient("grant-b")
	time.Sleep(1300 * time.Millisecond) // outlive the host timeouts
	grantShort := newClient("grant-short")
	waitMethod, err := grpcws.NewMethod("/test.Service/Wait", grpcws.UnaryMode, grpcws.StringCodec{}, grpcws.StringCodec{})
	if err != nil {
		t.Fatal(err)
	}
	expiryResult := make(chan error, 1)
	go func() { _, err := grpcws.UnaryMethod(ctx, grantShort, waitMethod, "expiry"); expiryResult <- err }()
	select {
	case <-waitStarted:
	case <-ctx.Done():
		t.Fatal("expiring extended CONNECT call did not start")
	}
	select {
	case err := <-expiryResult:
		if err == nil {
			t.Fatal("expired extended CONNECT call succeeded")
		}
	case <-ctx.Done():
		t.Fatal("expiry did not stop the extended CONNECT call")
	}
	select {
	case <-waitCanceled:
	case <-ctx.Done():
		t.Fatal("expiry did not cancel the upstream request")
	}
	callCtx, callCancel := context.WithCancel(ctx)
	defer callCancel()
	waitResult := make(chan error, 1)
	go func() { _, err := grpcws.UnaryMethod(callCtx, grantA, waitMethod, "wait"); waitResult <- err }()
	select {
	case <-waitStarted:
	case <-ctx.Done():
		t.Fatal("extended CONNECT upstream call did not start")
	}
	callB := func(value string) error {
		_, err := grpcws.Unary(ctx, grantB, "/test.Service/Call", value, grpcws.StringCodec{}, grpcws.StringCodec{})
		return err
	}
	if err := callB("before-revoke"); err != nil {
		t.Fatal(err)
	}
	bridge.RevokeSession("grant-a", 1)
	select {
	case err := <-waitResult:
		if err == nil {
			t.Fatal("revoked extended CONNECT call succeeded")
		}
	case <-ctx.Done():
		t.Fatal("extended CONNECT revocation did not stop the call")
	}
	select {
	case <-waitCanceled:
	case <-ctx.Done():
		t.Fatal("revocation did not cancel the extended CONNECT upstream request")
	}
	if err := callB("after-revoke"); err != nil {
		t.Fatalf("unrelated extended CONNECT session failed after revocation: %v", err)
	}
	drainResult := make(chan error, 1)
	go func() { _, err := grpcws.UnaryMethod(ctx, grantB, waitMethod, "drain"); drainResult <- err }()
	select {
	case <-waitStarted:
	case <-ctx.Done():
		t.Fatal("extended CONNECT drain call did not start")
	}
	drainCtx, stopDrain := context.WithTimeout(ctx, 50*time.Millisecond)
	err = bridge.Drain(drainCtx)
	stopDrain()
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("drain active extended CONNECT tunnel = %v, want context deadline", err)
	}
	select {
	case err := <-drainResult:
		if err == nil {
			t.Fatal("active extended CONNECT call succeeded after drain deadline")
		}
	case <-ctx.Done():
		t.Fatal("drain did not stop active extended CONNECT call")
	}
	select {
	case <-waitCanceled:
	case <-ctx.Done():
		t.Fatal("drain did not cancel extended CONNECT upstream request")
	}
}

func TestTunnelAuthenticationAndProtocolFailuresDoNotFallback(t *testing.T) {
	bridge, err := tunnel.New(tunnel.Config{
		Routes: map[string]string{"/test.Service/Call": "https://service.example"},
		Authorize: func(context.Context, identity.Principal, string, grpcws.Metadata) identity.Outcome {
			return identity.Allow()
		},
		Delegate: func(context.Context, identity.Principal, string, time.Time) (string, error) {
			return "service-token", nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	server, err := wire.New(wire.WithAuthenticator("wire-test", testAuthenticator{}))
	if err != nil {
		t.Fatal(err)
	}
	front := httptest.NewServer(server.Wrap(bridge))
	t.Cleanup(front.Close)

	for _, tc := range []struct {
		name       string
		auth       bool
		offer      string
		wantStatus int
	}{
		{name: "authentication failure", offer: grpcws.Subprotocol, wantStatus: http.StatusUnauthorized},
		{name: "omitted offer", auth: true, wantStatus: http.StatusBadRequest},
		{name: "unsupported offer", auth: true, offer: "grpc-ws.v0", wantStatus: http.StatusBadRequest},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req, err := http.NewRequest(http.MethodGet, front.URL+"/", nil)
			if err != nil {
				t.Fatal(err)
			}
			req.Header.Set("Origin", front.URL)
			if tc.offer != "" {
				req.Header.Set("Connection", "Upgrade")
				req.Header.Set("Upgrade", "websocket")
				req.Header.Set("Sec-WebSocket-Version", "13")
				req.Header.Set("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ==")
				req.Header.Set("Sec-WebSocket-Protocol", tc.offer)
			}
			if tc.auth {
				req.Header.Set("Authorization", "Bearer ingress-credential")
			}
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			_ = resp.Body.Close()
			if resp.StatusCode != tc.wantStatus {
				t.Fatalf("response status got %d, want %d", resp.StatusCode, tc.wantStatus)
			}
		})
	}
}

func TestTunnelSelectsSupportedProtocolFromOrderedOffers(t *testing.T) {
	bridge, err := tunnel.New(tunnel.Config{
		Routes: map[string]string{"/test.Service/Call": "https://service.example"},
		Authorize: func(context.Context, identity.Principal, string, grpcws.Metadata) identity.Outcome {
			return identity.Allow()
		},
		Delegate: func(context.Context, identity.Principal, string, time.Time) (string, error) {
			return "service-token", nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	server, err := wire.New(wire.WithAuthenticator("wire-test", testAuthenticator{}))
	if err != nil {
		t.Fatal(err)
	}
	front := httptest.NewServer(server.Wrap(bridge))
	t.Cleanup(front.Close)
	address := strings.TrimPrefix(front.URL, "http://")
	conn, err := net.Dial("tcp", address)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	request := fmt.Sprintf("GET / HTTP/1.1\r\nHost: %s\r\nAuthorization: Bearer ingress-credential\r\nOrigin: %s\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Protocol: other.v2, %s\r\n\r\n", address, front.URL, grpcws.Subprotocol)
	if _, err := conn.Write([]byte(request)); err != nil {
		t.Fatal(err)
	}
	resp, err := http.ReadResponse(bufio.NewReader(conn), &http.Request{Method: http.MethodGet})
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusSwitchingProtocols || resp.Header.Get("Sec-WebSocket-Protocol") != grpcws.Subprotocol {
		t.Fatalf("negotiation got status %d and selected %q, want 101 and %q", resp.StatusCode, resp.Header.Get("Sec-WebSocket-Protocol"), grpcws.Subprotocol)
	}
}

func TestNewRejectsInsecureOrIncompleteConfiguration(t *testing.T) {
	for _, tc := range []struct {
		name string
		cfg  tunnel.Config
	}{
		{name: "missing authorizer", cfg: tunnel.Config{Routes: map[string]string{"/test.Service/Call": "https://service.example"}, Delegate: func(context.Context, identity.Principal, string, time.Time) (string, error) { return "token", nil }}},
		{name: "http route", cfg: tunnel.Config{Routes: map[string]string{"/test.Service/Call": "http://service.example"}, Authorize: func(context.Context, identity.Principal, string, grpcws.Metadata) identity.Outcome {
			return identity.Allow()
		}, Delegate: func(context.Context, identity.Principal, string, time.Time) (string, error) { return "token", nil }}},
		{name: "credential route", cfg: tunnel.Config{Routes: map[string]string{"/test.Service/Call": "https://user:pass@service.example"}, Authorize: func(context.Context, identity.Principal, string, grpcws.Metadata) identity.Outcome {
			return identity.Allow()
		}, Delegate: func(context.Context, identity.Principal, string, time.Time) (string, error) { return "token", nil }}},
		{name: "protected metadata allowlist", cfg: tunnel.Config{Routes: map[string]string{"/test.Service/Call": "https://service.example"}, MetadataKeys: []string{"authorization"}, Authorize: func(context.Context, identity.Principal, string, grpcws.Metadata) identity.Outcome {
			return identity.Allow()
		}, Delegate: func(context.Context, identity.Principal, string, time.Time) (string, error) { return "token", nil }}},
		{name: "disabled TLS verification", cfg: tunnel.Config{Routes: map[string]string{"/test.Service/Call": "https://service.example"}, TLSConfig: &tls.Config{InsecureSkipVerify: true}, Authorize: func(context.Context, identity.Principal, string, grpcws.Metadata) identity.Outcome {
			return identity.Allow()
		}, Delegate: func(context.Context, identity.Principal, string, time.Time) (string, error) { return "token", nil }}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := tunnel.New(tc.cfg); err == nil {
				t.Fatal("New succeeded for invalid configuration")
			}
		})
	}
}
