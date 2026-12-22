//go:build !js || !wasm

package wire_test

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"net"
	"net/http"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	wire "github.com/monstercameron/GoWebFrameWire/wire"
)

// fakeH3 is an HTTP3Server double. It records the wiring Serve hands it and
// returns once Shutdown is called, as the interface requires.
type fakeH3 struct {
	serveErr   error
	stop       chan struct{}
	stopOnce   sync.Once
	mu         sync.Mutex
	nextProtos []string
	handler    http.Handler
	draining   func() bool
	shutdownAt bool // Draining() was true when Shutdown ran
	shutdowns  int
	serving    chan struct{}
	servedDone chan struct{}
	closedPC   chan struct{}
}

func newFakeH3(serveErr error) *fakeH3 {
	return &fakeH3{serveErr: serveErr, stop: make(chan struct{}), serving: make(chan struct{}), servedDone: make(chan struct{}), closedPC: make(chan struct{})}
}

func (f *fakeH3) Serve(conn net.PacketConn, cfg *tls.Config, h http.Handler) error {
	defer close(f.servedDone)
	defer func() { _ = conn.Close(); close(f.closedPC) }()
	f.mu.Lock()
	f.nextProtos = append([]string(nil), cfg.NextProtos...)
	f.handler = h
	f.mu.Unlock()
	close(f.serving)
	if f.serveErr != nil {
		return f.serveErr
	}
	<-f.stop
	return http.ErrServerClosed
}

func (f *fakeH3) Shutdown(context.Context) error {
	f.mu.Lock()
	f.shutdowns++
	if f.draining != nil {
		f.shutdownAt = f.draining()
	}
	f.mu.Unlock()
	f.stopOnce.Do(func() { close(f.stop) })
	return nil
}

// hookSource adds the optional ALPN and HTTP challenge hooks to a certificate.
type hookSource struct {
	wire.TLSSource
	alpn []string
	hook func(http.Handler) http.Handler
}

func (h hookSource) NextProtos() []string { return h.alpn }

func (h hookSource) HTTPHandler(fallback http.Handler) http.Handler { return h.hook(fallback) }

// runSource adds a background Run that records its lifecycle.
type runSource struct {
	wire.TLSSource
	run func(context.Context) error
}

func (r runSource) Run(ctx context.Context) error { return r.run(ctx) }

type running struct {
	cancel   context.CancelFunc
	done     chan error
	addrs    wire.Addrs
	finished bool
	result   error
}

// startServe runs Serve in the background and waits until its listeners bind.
func startServe(t *testing.T, s *wire.Server, h http.Handler, l wire.Listen) *running {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	started := make(chan wire.Addrs, 1)
	l.Started = func(a wire.Addrs) { started <- a }
	done := make(chan error, 1)
	go func() { done <- wire.Serve(ctx, s, h, l) }()
	r := &running{cancel: cancel, done: done}
	select {
	case r.addrs = <-started:
	case err := <-done:
		cancel()
		t.Fatalf("Serve returned before binding: %v", err)
	case <-time.After(5 * time.Second):
		cancel()
		t.Fatal("Serve did not bind")
	}
	t.Cleanup(func() {
		if !r.finished {
			_ = r.wait(t)
		}
	})
	return r
}

// wait cancels the server and returns Serve's result within a bound.
func (r *running) wait(t *testing.T) error {
	t.Helper()
	if r.finished {
		return r.result
	}
	r.cancel()
	select {
	case err := <-r.done:
		r.finished, r.result = true, err
		return err
	case <-time.After(15 * time.Second):
		t.Fatal("Serve did not return")
		return nil
	}
}

func newServer(t *testing.T, opts ...wire.Option) *wire.Server {
	t.Helper()
	s, err := wire.New(opts...)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func noRedirectClient() *http.Client {
	return &http.Client{
		Transport:     &http.Transport{},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
}

func tlsClient(t *testing.T, src wire.TLSSource) *http.Client {
	t.Helper()
	cert, err := src.GetCertificate(&tls.ClientHelloInfo{})
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	pool.AddCert(cert.Leaf)
	return &http.Client{
		Transport: &http.Transport{
			TLSClientConfig:   &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12},
			ForceAttemptHTTP2: true,
		},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
}

func get(t *testing.T, c *http.Client, url, host string) *http.Response {
	t.Helper()
	req, err := http.NewRequest(http.MethodGet, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	if host != "" {
		req.Host = host
	}
	resp, err := c.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	return resp
}

func appHandler(body string) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, body)
	})
}

func TestServeRejectsInvalidConfigurationBeforeBinding(t *testing.T) {
	src := wire.SelfSigned("127.0.0.1")
	var zero wire.Server
	good := newServer(t)
	tests := []struct {
		name string
		s    *wire.Server
		h    http.Handler
		l    wire.Listen
	}{
		{name: "nil server", s: nil, h: appHandler("x"), l: wire.Listen{HTTP: "127.0.0.1:0"}},
		{name: "zero-value server", s: &zero, h: appHandler("x"), l: wire.Listen{HTTP: "127.0.0.1:0"}},
		{name: "nil handler", s: good, h: nil, l: wire.Listen{HTTP: "127.0.0.1:0"}},
		{name: "no address", s: good, h: appHandler("x")},
		{name: "invalid HTTP address", s: good, h: appHandler("x"), l: wire.Listen{HTTP: "nope"}},
		{name: "invalid HTTPS address", s: good, h: appHandler("x"), l: wire.Listen{HTTPS: "127.0.0.1", TLS: src}},
		{name: "HTTPS without TLS", s: good, h: appHandler("x"), l: wire.Listen{HTTPS: "127.0.0.1:0"}},
		{name: "TLS without HTTPS", s: good, h: appHandler("x"), l: wire.Listen{HTTP: "127.0.0.1:0", TLS: src}},
		{name: "HTTP3 without HTTPS", s: good, h: appHandler("x"), l: wire.Listen{HTTP: "127.0.0.1:0", HTTP3: newFakeH3(nil)}},
		{name: "AltSvcPort without HTTPS", s: good, h: appHandler("x"), l: wire.Listen{HTTP: "127.0.0.1:0", AltSvcPort: 443}},
		{name: "AltSvcPort out of range", s: good, h: appHandler("x"), l: wire.Listen{HTTPS: "127.0.0.1:0", TLS: src, AltSvcPort: 70000}},
		{name: "negative shutdown timeout", s: good, h: appHandler("x"), l: wire.Listen{HTTP: "127.0.0.1:0", ShutdownTimeout: -time.Second}},
		{name: "probe without slash", s: good, h: appHandler("x"), l: wire.Listen{HTTP: "127.0.0.1:0", Probes: []string{"healthz"}}},
		{name: "unloadable certificate files", s: good, h: appHandler("x"), l: wire.Listen{HTTPS: "127.0.0.1:0", TLS: wire.CertFiles("/no/such/cert.pem", "/no/such/key.pem")}},
		{name: "self-signed with empty host", s: good, h: appHandler("x"), l: wire.Listen{HTTPS: "127.0.0.1:0", TLS: wire.SelfSigned("")}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			started := false
			tc.l.Started = func(wire.Addrs) { started = true }
			done := make(chan error, 1)
			go func() { done <- wire.Serve(context.Background(), tc.s, tc.h, tc.l) }()
			select {
			case err := <-done:
				if err == nil {
					t.Fatal("Serve error = nil, want validation error")
				}
			case <-time.After(5 * time.Second):
				t.Fatal("Serve did not reject invalid configuration")
			}
			if started {
				t.Fatal("Serve bound listeners for invalid configuration")
			}
		})
	}
}

func TestServeHTTPServesHTTP1AndCleartextHTTP2(t *testing.T) {
	s := newServer(t)
	r := startServe(t, s, appHandler("plain"), wire.Listen{HTTP: "127.0.0.1:0"})

	resp := get(t, noRedirectClient(), "http://"+r.addrs.HTTP+"/", "")
	if resp.StatusCode != http.StatusOK || resp.ProtoMajor != 1 {
		t.Fatalf("HTTP/1 = %d %s, want 200 over HTTP/1.x", resp.StatusCode, resp.Proto)
	}

	var p http.Protocols
	p.SetUnencryptedHTTP2(true)
	c := &http.Client{Transport: &http.Transport{Protocols: &p}}
	req, _ := http.NewRequest(http.MethodGet, "http://"+r.addrs.HTTP+"/", nil)
	h2, err := c.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = h2.Body.Close()
	if h2.ProtoMajor != 2 || h2.StatusCode != http.StatusOK {
		t.Fatalf("h2c = %d %s, want 200 over HTTP/2", h2.StatusCode, h2.Proto)
	}
	if err := r.wait(t); err != nil {
		t.Fatalf("clean stop error = %v, want nil", err)
	}
}

func TestServeRedirectsToHTTPSAndKeepsProbes(t *testing.T) {
	src := wire.SelfSigned("127.0.0.1", "localhost")
	tests := []struct {
		name     string
		altPort  int
		host     string
		path     string
		wantLoc  string
		wantCode int
	}{
		{name: "port 443 omitted", altPort: 443, host: "example.test:8080", path: "/a?x=1", wantLoc: "https://example.test/a?x=1", wantCode: http.StatusPermanentRedirect},
		{name: "public port used", altPort: 8443, host: "example.test:8080", path: "/b", wantLoc: "https://example.test:8443/b", wantCode: http.StatusPermanentRedirect},
		{name: "bound port used when zero", altPort: 0, host: "example.test", path: "/c", wantLoc: "https://example.test:", wantCode: http.StatusPermanentRedirect},
		{name: "IPv6 literal bracketed", altPort: 8443, host: "[::1]:8080", path: "/d", wantLoc: "https://[::1]:8443/d", wantCode: http.StatusPermanentRedirect},
		{name: "invalid host rejected", altPort: 443, host: "user@evil.test", path: "/e", wantCode: http.StatusBadRequest},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			s := newServer(t)
			app := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.WriteString(w, "app:"+r.URL.Path)
			})
			r := startServe(t, s, app, wire.Listen{HTTP: "127.0.0.1:0", HTTPS: "127.0.0.1:0", TLS: src, AltSvcPort: tc.altPort, Probes: []string{"/livez"}})
			resp := get(t, noRedirectClient(), "http://"+r.addrs.HTTP+tc.path, tc.host)
			if resp.StatusCode != tc.wantCode {
				t.Fatalf("status = %d, want %d", resp.StatusCode, tc.wantCode)
			}
			if tc.wantLoc != "" {
				loc := resp.Header.Get("Location")
				if tc.altPort == 0 {
					if !strings.HasPrefix(loc, tc.wantLoc) || !strings.HasSuffix(loc, tc.path) {
						t.Fatalf("Location = %q, want the bound HTTPS port", loc)
					}
				} else if loc != tc.wantLoc {
					t.Fatalf("Location = %q, want %q", loc, tc.wantLoc)
				}
			}
		})
	}

	s := newServer(t)
	r := startServe(t, s, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, "probe")
	}), wire.Listen{HTTP: "127.0.0.1:0", HTTPS: "127.0.0.1:0", TLS: src, Probes: []string{"/livez"}})
	for _, path := range []string{"/livez"} {
		resp := get(t, noRedirectClient(), "http://"+r.addrs.HTTP+path, "example.test")
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("probe %s = %d, want 200 from the app", path, resp.StatusCode)
		}
	}
	resp := get(t, noRedirectClient(), "http://"+r.addrs.HTTP+"/healthz", "example.test")
	if resp.StatusCode != http.StatusPermanentRedirect {
		t.Fatalf("/healthz not in custom probe list = %d, want redirect", resp.StatusCode)
	}
}

func TestServeHTTPSNegotiatesALPNAndAdvertisesHTTP3(t *testing.T) {
	src := wire.SelfSigned("127.0.0.1", "localhost")
	h3 := newFakeH3(nil)
	s := newServer(t)
	r := startServe(t, s, appHandler("secure"), wire.Listen{HTTPS: "127.0.0.1:0", TLS: src, HTTP3: h3, AltSvcPort: 8443})

	c := tlsClient(t, src)
	resp := get(t, c, "https://"+r.addrs.HTTPS+"/", "")
	if resp.ProtoMajor != 2 {
		t.Fatalf("ALPN negotiated %s, want HTTP/2", resp.Proto)
	}
	if got := resp.Header.Get("Alt-Svc"); got != `h3=":8443"; ma=86400` {
		t.Fatalf("Alt-Svc = %q, want h3 on public port 8443", got)
	}
	http1 := tlsClient(t, src)
	http1.Transport.(*http.Transport).ForceAttemptHTTP2 = false
	http1.Transport.(*http.Transport).TLSClientConfig.NextProtos = []string{"http/1.1"}
	resp = get(t, http1, "https://"+r.addrs.HTTPS+"/", "")
	if resp.ProtoMajor != 1 || resp.Header.Get("Alt-Svc") == "" {
		t.Fatalf("HTTP/1.1 response = %s with Alt-Svc %q, want Alt-Svc on h1", resp.Proto, resp.Header.Get("Alt-Svc"))
	}

	old := &tls.Config{RootCAs: nil, MaxVersion: tls.VersionTLS11, InsecureSkipVerify: true}
	conn, err := tls.Dial("tcp", r.addrs.HTTPS, old)
	if err == nil {
		_ = conn.Close()
		t.Fatal("TLS 1.1 handshake succeeded, want TLS 1.2 minimum")
	}

	if err := r.wait(t); err != nil {
		t.Fatalf("clean stop error = %v", err)
	}
	h3.mu.Lock()
	defer h3.mu.Unlock()
	for _, p := range h3.nextProtos {
		if p == "acme-tls/1" || p == "h2" || p == "http/1.1" {
			t.Fatalf("QUIC ALPN = %v, want h3 only", h3.nextProtos)
		}
	}
	if len(h3.nextProtos) != 1 || h3.nextProtos[0] != "h3" {
		t.Fatalf("QUIC ALPN = %v, want [h3]", h3.nextProtos)
	}
}

func TestServeOmitsAltSvcWithoutHTTP3(t *testing.T) {
	src := wire.SelfSigned("127.0.0.1")
	s := newServer(t)
	r := startServe(t, s, appHandler("x"), wire.Listen{HTTPS: "127.0.0.1:0", TLS: src})
	resp := get(t, tlsClient(t, src), "https://"+r.addrs.HTTPS+"/", "")
	if resp.Header.Get("Alt-Svc") != "" {
		t.Fatalf("Alt-Svc = %q, want none without HTTP/3", resp.Header.Get("Alt-Svc"))
	}
	_ = r.wait(t)
}

func TestServeACMEHookRunsBeforeRedirectAndProbesWin(t *testing.T) {
	src := hookSource{
		TLSSource: wire.SelfSigned("127.0.0.1", "localhost"),
		alpn:      []string{"acme-tls/1"},
		hook: func(fallback http.Handler) http.Handler {
			return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if strings.HasPrefix(r.URL.Path, "/.well-known/acme-challenge/") {
					_, _ = io.WriteString(w, "token-answer")
					return
				}
				fallback.ServeHTTP(w, r)
			})
		},
	}
	s := newServer(t)
	r := startServe(t, s, appHandler("app"), wire.Listen{HTTP: "127.0.0.1:0", HTTPS: "127.0.0.1:0", TLS: src})

	resp := get(t, noRedirectClient(), "http://"+r.addrs.HTTP+"/.well-known/acme-challenge/tok", "example.test")
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("challenge status = %d, want 200 from the hook", resp.StatusCode)
	}
	resp = get(t, noRedirectClient(), "http://"+r.addrs.HTTP+"/page", "example.test")
	if resp.StatusCode != http.StatusPermanentRedirect {
		t.Fatalf("non-challenge status = %d, want redirect through the hook", resp.StatusCode)
	}
	resp = get(t, noRedirectClient(), "http://"+r.addrs.HTTP+"/readyz", "example.test")
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("probe status = %d, want the app probe to win", resp.StatusCode)
	}

	// A hook that answers everything must still leave probes to the app.
	greedy := hookSource{
		TLSSource: wire.SelfSigned("127.0.0.1"),
		hook: func(http.Handler) http.Handler {
			return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(http.StatusTeapot)
			})
		},
	}
	g := startServe(t, newServer(t), appHandler("app"), wire.Listen{HTTP: "127.0.0.1:0", HTTPS: "127.0.0.1:0", TLS: greedy})
	resp = get(t, noRedirectClient(), "http://"+g.addrs.HTTP+"/healthz", "example.test")
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("probe behind greedy hook = %d, want 200", resp.StatusCode)
	}
	resp = get(t, noRedirectClient(), "http://"+g.addrs.HTTP+"/x", "example.test")
	if resp.StatusCode != http.StatusTeapot {
		t.Fatalf("non-probe behind greedy hook = %d, want hook response", resp.StatusCode)
	}
}

func TestServeTLSSourceRunIsOwnedAndJoined(t *testing.T) {
	var mu sync.Mutex
	started, stopped := false, false
	src := runSource{
		TLSSource: wire.SelfSigned("127.0.0.1"),
		run: func(ctx context.Context) error {
			mu.Lock()
			started = true
			mu.Unlock()
			<-ctx.Done()
			mu.Lock()
			stopped = true
			mu.Unlock()
			return nil
		},
	}
	s := newServer(t)
	r := startServe(t, s, appHandler("x"), wire.Listen{HTTPS: "127.0.0.1:0", TLS: src})
	if err := r.wait(t); err != nil {
		t.Fatalf("clean stop error = %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if !started || !stopped {
		t.Fatalf("Run started=%v stopped=%v before Serve returned, want both", started, stopped)
	}
}

func TestServeReportsRunnerExitBeforeShutdownAsFailure(t *testing.T) {
	src := runSource{TLSSource: wire.SelfSigned("127.0.0.1"), run: func(context.Context) error {
		return errors.New("issuance failed")
	}}
	done := make(chan error, 1)
	go func() {
		done <- wire.Serve(context.Background(), newServer(t), appHandler("x"), wire.Listen{HTTPS: "127.0.0.1:0", TLS: src})
	}()
	select {
	case err := <-done:
		if err == nil || !strings.Contains(err.Error(), "issuance failed") {
			t.Fatalf("Serve error = %v, want the runner failure", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Serve did not stop after the runner failed")
	}
}

func TestServeDrainWithdrawsReadinessAndFinishesInFlightRequests(t *testing.T) {
	const delay = time.Second
	var s *wire.Server
	entered := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseSlow := func() { releaseOnce.Do(func() { close(release) }) }
	app := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/readyz":
			if s.Draining() {
				http.Error(w, "draining", http.StatusServiceUnavailable)
				return
			}
			_, _ = io.WriteString(w, "ready")
		case "/slow":
			close(entered)
			<-release
			_, _ = io.WriteString(w, "done")
		default:
			_, _ = io.WriteString(w, "fast")
		}
	})
	src := wire.SelfSigned("127.0.0.1")
	s = newServer(t, wire.WithDrainDelay(delay))
	h3 := newFakeH3(nil)
	h3.draining = s.Draining
	r := startServe(t, s, app, wire.Listen{HTTP: "127.0.0.1:0", HTTPS: "127.0.0.1:0", TLS: src, HTTP3: h3})
	t.Cleanup(releaseSlow)

	secure := tlsClient(t, src)
	slow := make(chan string, 1)
	go func() {
		resp, err := secure.Get("https://" + r.addrs.HTTPS + "/slow")
		if err != nil {
			slow <- err.Error()
			return
		}
		body, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		slow <- string(body)
	}()
	<-entered

	start := time.Now()
	r.cancel()
	for !s.Draining() {
		time.Sleep(time.Millisecond)
	}

	resp := get(t, noRedirectClient(), "http://"+r.addrs.HTTP+"/readyz", "example.test")
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("/readyz during delay = %d, want 503", resp.StatusCode)
	}
	resp = get(t, secure, "https://"+r.addrs.HTTPS+"/fast", "")
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("new request during delay = %d, want 200", resp.StatusCode)
	}

	releaseSlow()
	if got := <-slow; got != "done" {
		t.Fatalf("in-flight response = %q, want done", got)
	}
	if err := r.wait(t); err != nil {
		t.Fatalf("clean stop error = %v", err)
	}
	if elapsed := time.Since(start); elapsed < delay {
		t.Fatalf("stop took %v, want at least the %v drain delay", elapsed, delay)
	}
	h3.mu.Lock()
	defer h3.mu.Unlock()
	if !h3.shutdownAt {
		t.Fatal("HTTP/3 shut down before readiness was withdrawn")
	}
	if h3.shutdowns != 1 {
		t.Fatalf("HTTP/3 Shutdown calls = %d, want 1", h3.shutdowns)
	}
}

func TestServeListenerFailureStopsOtherListenersAndJoinsError(t *testing.T) {
	h3 := newFakeH3(errors.New("quic socket broke"))
	s := newServer(t)
	done := make(chan error, 1)
	go func() {
		done <- wire.Serve(context.Background(), s, appHandler("x"), wire.Listen{
			HTTP:  "127.0.0.1:0",
			HTTPS: "127.0.0.1:0",
			TLS:   wire.SelfSigned("127.0.0.1"),
			HTTP3: h3,
		})
	}()
	select {
	case err := <-done:
		if err == nil || !strings.Contains(err.Error(), "quic socket broke") {
			t.Fatalf("Serve error = %v, want the HTTP/3 failure", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Serve did not stop after a listener failed")
	}
	h3.mu.Lock()
	defer h3.mu.Unlock()
	if h3.shutdowns != 1 {
		t.Fatalf("failed listener's siblings not shut down; HTTP/3 Shutdown calls = %d", h3.shutdowns)
	}
}

func TestServeBindFailureClosesEarlierListeners(t *testing.T) {
	occupied, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer occupied.Close()
	httpAddr := freeTCPAddr(t)

	err = wire.Serve(context.Background(), newServer(t), appHandler("x"), wire.Listen{
		HTTP:  httpAddr,
		HTTPS: occupied.Addr().String(),
		TLS:   wire.SelfSigned("127.0.0.1"),
	})
	if err == nil {
		t.Fatal("Serve error = nil, want HTTPS bind failure")
	}
	ln, err := net.Listen("tcp", httpAddr)
	if err != nil {
		t.Fatalf("HTTP listener leaked after HTTPS bind failure: %v", err)
	}
	_ = ln.Close()
}

func TestServeHTTP3BindFailureClosesTCPListeners(t *testing.T) {
	httpsAddr := freeTCPAddr(t)
	_, port, _ := net.SplitHostPort(httpsAddr)
	udp, err := net.ListenPacket("udp", net.JoinHostPort("127.0.0.1", port))
	if err != nil {
		t.Skipf("cannot reserve UDP port %s: %v", port, err)
	}
	defer udp.Close()
	httpAddr := freeTCPAddr(t)

	err = wire.Serve(context.Background(), newServer(t), appHandler("x"), wire.Listen{
		HTTP:  httpAddr,
		HTTPS: httpsAddr,
		TLS:   wire.SelfSigned("127.0.0.1"),
		HTTP3: newFakeH3(nil),
	})
	if err == nil {
		t.Fatal("Serve error = nil, want HTTP/3 bind failure")
	}
	for _, addr := range []string{httpAddr, httpsAddr} {
		ln, err := net.Listen("tcp", addr)
		if err != nil {
			t.Fatalf("TCP listener %s leaked after HTTP/3 bind failure: %v", addr, err)
		}
		_ = ln.Close()
	}
}

func TestServeReadTimeoutIsConfigurable(t *testing.T) {
	for _, tc := range []struct {
		name    string
		timeout time.Duration
		cut     bool
	}{{"short", 150 * time.Millisecond, true}, {"off", -1, false}} {
		t.Run(tc.name, func(t *testing.T) {
			readErr := make(chan error, 1)
			r := startServe(t, newServer(t), http.HandlerFunc(func(_ http.ResponseWriter, req *http.Request) {
				_, err := io.Copy(io.Discard, req.Body)
				readErr <- err
			}), wire.Listen{HTTP: "127.0.0.1:0", ReadTimeout: tc.timeout})
			body, upload := io.Pipe()
			go func() {
				_, _ = upload.Write([]byte("first"))
				time.Sleep(400 * time.Millisecond)
				_, _ = upload.Write([]byte("last"))
				_ = upload.Close()
			}()
			client := noRedirectClient()
			defer client.CloseIdleConnections()
			resp, err := client.Post("http://"+r.addrs.HTTP, "text/plain", body)
			if err == nil {
				_ = resp.Body.Close()
			}
			if err := <-readErr; (err != nil) != tc.cut {
				t.Fatalf("slow body read error = %v, want cut off = %v", err, tc.cut)
			}
		})
	}
}

func TestServeShutdownTimeoutForcesClose(t *testing.T) {
	entered := make(chan struct{})
	app := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(entered)
		<-r.Context().Done()
	})
	s := newServer(t)
	r := startServe(t, s, app, wire.Listen{HTTP: "127.0.0.1:0", ShutdownTimeout: 100 * time.Millisecond})
	go func() {
		resp, err := http.Get("http://" + r.addrs.HTTP + "/stuck")
		if err == nil {
			_ = resp.Body.Close()
		}
	}()
	<-entered
	start := time.Now()
	err := r.wait(t)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Serve error = %v, want deadline exceeded after forced close", err)
	}
	if elapsed := time.Since(start); elapsed > 5*time.Second {
		t.Fatalf("forced stop took %v, want close near the 100ms deadline", elapsed)
	}
}

func TestServeStartedReportsBoundAddressesAndSafeDefaults(t *testing.T) {
	h3 := newFakeH3(nil)
	src := wire.SelfSigned("127.0.0.1")
	s := newServer(t)
	r := startServe(t, s, appHandler("x"), wire.Listen{HTTP: "127.0.0.1:0", HTTPS: "127.0.0.1:0", TLS: src, HTTP3: h3})
	if r.addrs.HTTP == "" || r.addrs.HTTPS == "" || r.addrs.HTTP3 == "" {
		t.Fatalf("addrs = %+v, want HTTP, HTTPS and HTTP3", r.addrs)
	}
	_, httpsPort, _ := net.SplitHostPort(r.addrs.HTTPS)
	_, h3Port, _ := net.SplitHostPort(r.addrs.HTTP3)
	if httpsPort != h3Port {
		t.Fatalf("HTTP/3 port = %s, want the bound HTTPS port %s", h3Port, httpsPort)
	}
	<-h3.serving
	h3.mu.Lock()
	h := h3.handler
	h3.mu.Unlock()
	if h == nil {
		t.Fatal("HTTP/3 received no handler")
	}
	_ = r.wait(t)
}

func TestServeReleasesGoroutinesAfterStop(t *testing.T) {
	baseline := settledGoroutines()
	src := wire.SelfSigned("127.0.0.1")
	client := noRedirectClient()
	for range 2 {
		s := newServer(t)
		r := startServe(t, s, appHandler("x"), wire.Listen{HTTP: "127.0.0.1:0", HTTPS: "127.0.0.1:0", TLS: src, HTTP3: newFakeH3(nil)})
		resp := get(t, client, "http://"+r.addrs.HTTP+"/", "example.test")
		if resp.StatusCode != http.StatusPermanentRedirect {
			t.Fatalf("status = %d, want redirect", resp.StatusCode)
		}
		if err := r.wait(t); err != nil {
			t.Fatalf("clean stop error = %v", err)
		}
	}
	client.CloseIdleConnections()
	deadline := time.Now().Add(5 * time.Second)
	for {
		if n := runtime.NumGoroutine(); n <= baseline {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("goroutines = %d after stop, baseline %d", runtime.NumGoroutine(), baseline)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// settledGoroutines returns the goroutine count after background work settles.
func settledGoroutines() int {
	for range 5 {
		runtime.Gosched()
		time.Sleep(10 * time.Millisecond)
	}
	return runtime.NumGoroutine()
}

func freeTCPAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	return addr
}
