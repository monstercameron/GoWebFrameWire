//go:build !js || !wasm

package gateway

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"
)

func TestGatewayHTTP2TLSTrailersAndFramedBytes(t *testing.T) {
	const (
		host  = "grpc.example.test"
		frame = "\x00\x00\x00\x00\x05hello"
	)
	type observed struct {
		proto string
		host  string
		te    string
		body  []byte
	}
	backendSeen := make(chan observed, 1)
	backend := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, "read request", http.StatusInternalServerError)
			return
		}
		backendSeen <- observed{proto: r.Proto, host: r.Host, te: r.Header.Get("Te"), body: body}
		w.Header().Set("Content-Type", "application/grpc")
		w.Header().Set("Trailer", "Grpc-Status, Grpc-Message, X-Backend-Trailer")
		w.WriteHeader(http.StatusOK)
		if _, err := w.Write([]byte(frame)); err != nil {
			return
		}
		w.Header().Set("Grpc-Status", "7")
		w.Header().Set("Grpc-Message", "permission denied")
		w.Header().Set("X-Backend-Trailer", "finished")
	}))
	backend.EnableHTTP2 = true
	backend.StartTLS()
	t.Cleanup(backend.Close)

	target, err := url.Parse(backend.URL)
	if err != nil {
		t.Fatal(err)
	}
	g, err := New(WithUpstream(host, Upstream{Target: target, Ready: alwaysReady}))
	if err != nil {
		t.Fatal(err)
	}
	backendRoots := x509.NewCertPool()
	backendRoots.AddCert(backend.Certificate())
	g.transport.TLSClientConfig = &tls.Config{RootCAs: backendRoots, MinVersion: tls.VersionTLS12}

	ingress := httptest.NewUnstartedServer(g.Handler())
	ingress.EnableHTTP2 = true
	ingress.StartTLS()
	t.Cleanup(func() {
		if err := g.Shutdown(context.Background()); err != nil {
			t.Errorf("Gateway.Shutdown() error = %v", err)
		}
		ingress.Close()
	})
	ingressRoots := x509.NewCertPool()
	ingressRoots.AddCert(ingress.Certificate())
	client := ingress.Client()
	client.Transport.(*http.Transport).TLSClientConfig = &tls.Config{RootCAs: ingressRoots, MinVersion: tls.VersionTLS12}

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, ingress.URL+"/example.Service/Call", bytes.NewReader([]byte(frame)))
	if err != nil {
		t.Fatal(err)
	}
	req.Host = host
	req.Header.Set("Content-Type", "application/grpc")
	req.Header.Set("Te", "trailers")
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	body, readErr := io.ReadAll(resp.Body)
	closeErr := resp.Body.Close()
	if readErr != nil {
		t.Fatal(readErr)
	}
	if closeErr != nil {
		t.Fatal(closeErr)
	}
	if got, want := resp.Proto, "HTTP/2.0"; got != want {
		t.Errorf("ingress protocol = %q, want %q", got, want)
	}
	if got, want := resp.StatusCode, http.StatusOK; got != want {
		t.Errorf("HTTP status = %d, want %d", got, want)
	}
	if got, want := string(body), frame; got != want {
		t.Errorf("response framed bytes = %q, want %q", got, want)
	}
	if got, want := resp.Trailer.Get("Grpc-Status"), "7"; got != want {
		t.Errorf("grpc-status trailer = %q, want %q", got, want)
	}
	if got, want := resp.Trailer.Get("Grpc-Message"), "permission denied"; got != want {
		t.Errorf("grpc-message trailer = %q, want %q", got, want)
	}
	if got, want := resp.Trailer.Get("X-Backend-Trailer"), "finished"; got != want {
		t.Errorf("backend metadata trailer = %q, want %q", got, want)
	}
	select {
	case got := <-backendSeen:
		if got.proto != "HTTP/2.0" {
			t.Errorf("backend protocol = %q, want HTTP/2.0", got.proto)
		}
		if got.host != host {
			t.Errorf("backend Host = %q, want %q", got.host, host)
		}
		if got.te != "trailers" {
			t.Errorf("backend TE = %q, want trailers", got.te)
		}
		if !bytes.Equal(got.body, []byte(frame)) {
			t.Errorf("backend framed bytes = %q, want %q", got.body, frame)
		}
	case <-ctx.Done():
		t.Fatalf("backend did not receive request: %v", ctx.Err())
	}
}

func TestGatewayHTTP2TLSDisconnectCancelsBackend(t *testing.T) {
	backendCanceled := make(chan struct{})
	backend := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/grpc")
		w.WriteHeader(http.StatusOK)
		if _, err := w.Write([]byte("\x00\x00\x00\x00\x00")); err != nil {
			return
		}
		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}
		<-r.Context().Done()
		close(backendCanceled)
	}))
	backend.EnableHTTP2 = true
	backend.StartTLS()
	t.Cleanup(backend.Close)
	target, err := url.Parse(backend.URL)
	if err != nil {
		t.Fatal(err)
	}
	g, err := New(WithUpstream("grpc.example.test", Upstream{Target: target, Ready: alwaysReady}))
	if err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	roots.AddCert(backend.Certificate())
	g.transport.TLSClientConfig = &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12}

	ingress := httptest.NewUnstartedServer(g.Handler())
	ingress.EnableHTTP2 = true
	ingress.StartTLS()
	t.Cleanup(func() {
		if err := g.Shutdown(context.Background()); err != nil {
			t.Errorf("Gateway.Shutdown() error = %v", err)
		}
		ingress.Close()
	})
	ingressRoots := x509.NewCertPool()
	ingressRoots.AddCert(ingress.Certificate())
	client := ingress.Client()
	client.Transport.(*http.Transport).TLSClientConfig = &tls.Config{RootCAs: ingressRoots, MinVersion: tls.VersionTLS12}

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	requestCtx, cancelRequest := context.WithCancel(ctx)
	req, err := http.NewRequestWithContext(requestCtx, http.MethodPost, ingress.URL+"/example.Service/Watch", bytes.NewReader([]byte("\x00\x00\x00\x00\x00")))
	if err != nil {
		t.Fatal(err)
	}
	req.Host = "grpc.example.test"
	req.Header.Set("Content-Type", "application/grpc")
	req.Header.Set("Te", "trailers")
	resp, err := client.Do(req)
	if err != nil {
		cancelRequest()
		t.Fatal(err)
	}
	if got, want := resp.Proto, "HTTP/2.0"; got != want {
		_ = resp.Body.Close()
		cancelRequest()
		t.Fatalf("ingress protocol = %q, want %q", got, want)
	}
	first := make([]byte, 5)
	if _, err := io.ReadFull(resp.Body, first); err != nil {
		_ = resp.Body.Close()
		cancelRequest()
		t.Fatalf("read first backend frame: %v", err)
	}
	cancelRequest()
	_ = resp.Body.Close()
	select {
	case <-backendCanceled:
	case <-ctx.Done():
		t.Fatal("client disconnect did not cancel backend request")
	}
}
