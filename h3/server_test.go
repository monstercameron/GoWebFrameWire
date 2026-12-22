package h3_test

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"io"
	"math/big"
	"net"
	"net/http"
	"testing"
	"time"

	"github.com/quic-go/quic-go/http3"

	"github.com/monstercameron/GoWebFrameWire/h3"
)

// testTLS returns a server config and a client trust pool for a fresh
// self-signed certificate valid for localhost and 127.0.0.1.
func testTLS(t *testing.T) (*tls.Config, *x509.CertPool) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "localhost"},
		NotBefore:    time.Now().Add(-time.Minute),
		NotAfter:     time.Now().Add(time.Hour),
		DNSNames:     []string{"localhost"},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, key.Public(), key)
	if err != nil {
		t.Fatal(err)
	}
	leaf, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	pool.AddCert(leaf)
	return &tls.Config{Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key, Leaf: leaf}}, MinVersion: tls.VersionTLS13}, pool
}

type harness struct {
	addr     string
	server   *h3.Server
	serve    chan error
	client   *http.Client
	rt       *http3.Transport
	served   bool
	serveErr error
}

// waitServe returns Serve's result once, so cleanup can wait on it too.
func (h *harness) waitServe(t *testing.T) error {
	t.Helper()
	if !h.served {
		select {
		case h.serveErr = <-h.serve:
			h.served = true
		case <-time.After(5 * time.Second):
			t.Fatal("Serve did not return after Shutdown")
		}
	}
	return h.serveErr
}

func start(t *testing.T, h http.Handler, opts ...h3.Option) *harness {
	t.Helper()
	cfg, pool := testTLS(t)
	pc, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := h3.New(opts...)
	serve := make(chan error, 1)
	go func() { serve <- srv.Serve(pc, cfg, h) }()
	rt := &http3.Transport{TLSClientConfig: &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS13}}
	hn := &harness{addr: pc.LocalAddr().String(), server: srv, serve: serve, rt: rt, client: &http.Client{Transport: rt}}
	t.Cleanup(func() {
		_ = rt.Close()
		_ = srv.Shutdown(context.Background())
		if !hn.served {
			select {
			case hn.serveErr = <-serve:
				hn.served = true
			case <-time.After(10 * time.Second):
				t.Error("Serve did not return after cleanup")
			}
		}
		_ = pc.Close()
	})
	return hn
}

func (h *harness) get(t *testing.T, path string) *http.Response {
	t.Helper()
	resp, err := h.client.Get("https://localhost:" + portOf(t, h.addr) + path)
	if err != nil {
		t.Fatal(err)
	}
	return resp
}

func portOf(t *testing.T, addr string) string {
	t.Helper()
	_, port, err := net.SplitHostPort(addr)
	if err != nil {
		t.Fatal(err)
	}
	return port
}

func TestServesHTTP3Requests(t *testing.T) {
	h := start(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, "hello "+r.URL.Path)
	}))
	resp := h.get(t, "/over-quic")
	body, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if err != nil {
		t.Fatal(err)
	}
	if resp.ProtoMajor != 3 {
		t.Fatalf("protocol = %s, want HTTP/3", resp.Proto)
	}
	if string(body) != "hello /over-quic" {
		t.Fatalf("body = %q", body)
	}
}

func TestShutdownFinishesSlowResponseInFlight(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})
	var handlerDone bool
	h := start(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, "start ")
		http.NewResponseController(w).Flush()
		close(entered)
		<-release
		_, _ = io.WriteString(w, "end")
		handlerDone = true
	}))
	resp := h.get(t, "/download")
	<-entered
	first := make([]byte, len("start "))
	if _, err := io.ReadFull(resp.Body, first); err != nil {
		t.Fatal(err)
	}

	shutdownErr := make(chan error, 1)
	shutdownStarted := make(chan struct{})
	var handlerDoneAtShutdownReturn bool
	go func() {
		close(shutdownStarted)
		err := h.server.Shutdown(context.Background())
		handlerDoneAtShutdownReturn = handlerDone
		shutdownErr <- err
	}()
	<-shutdownStarted
	// Let Shutdown begin draining before the response is released.
	time.Sleep(100 * time.Millisecond)
	close(release)

	rest, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if err != nil {
		t.Fatalf("in-flight body error = %v", err)
	}
	if got := string(first) + string(rest); got != "start end" {
		t.Fatalf("body = %q, want the complete download", got)
	}
	if err := <-shutdownErr; err != nil {
		t.Fatalf("graceful Shutdown error = %v, want nil", err)
	}
	if !handlerDoneAtShutdownReturn {
		t.Fatal("Shutdown returned before the in-flight handler finished")
	}
	if err := h.waitServe(t); !errors.Is(err, http.ErrServerClosed) {
		t.Fatalf("Serve error = %v, want http.ErrServerClosed", err)
	}
}

func TestShutdownDeadlineClosesStuckRequests(t *testing.T) {
	entered := make(chan struct{})
	h := start(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.NewResponseController(w).Flush()
		close(entered)
		<-r.Context().Done()
	}))
	go func() { _, _ = h.client.Get("https://localhost:" + portOf(t, h.addr) + "/stuck") }()
	<-entered

	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	start := time.Now()
	err := h.server.Shutdown(ctx)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Shutdown error = %v, want deadline exceeded", err)
	}
	if elapsed := time.Since(start); elapsed > 5*time.Second {
		t.Fatalf("Shutdown took %v after its deadline", elapsed)
	}
}

func TestShutdownBeforeServeReturnsServerClosed(t *testing.T) {
	cfg, _ := testTLS(t)
	srv := h3.New()
	if err := srv.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown before Serve error = %v, want nil", err)
	}
	pc, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer pc.Close()
	if err := srv.Serve(pc, cfg, http.NotFoundHandler()); !errors.Is(err, http.ErrServerClosed) {
		t.Fatalf("Serve after Shutdown error = %v, want http.ErrServerClosed", err)
	}
}

func TestServeRejectsMissingArguments(t *testing.T) {
	cfg, _ := testTLS(t)
	pc, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer pc.Close()
	srv := h3.New(h3.WithIdleTimeout(-time.Second))
	for _, tc := range []struct {
		name string
		pc   net.PacketConn
		cfg  *tls.Config
		h    http.Handler
	}{
		{name: "nil packet connection", pc: nil, cfg: cfg, h: http.NotFoundHandler()},
		{name: "nil TLS config", pc: pc, cfg: nil, h: http.NotFoundHandler()},
		{name: "nil handler", pc: pc, cfg: cfg, h: nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := srv.Serve(tc.pc, tc.cfg, tc.h); err == nil {
				t.Fatal("Serve error = nil, want validation error")
			}
		})
	}
}
