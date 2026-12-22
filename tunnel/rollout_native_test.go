//go:build !js || !wasm

package tunnel_test

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/monstercameron/GoWebFrameWerks/rpc/grpcws"
	"github.com/monstercameron/GoWebFrameWire/identity"
	"github.com/monstercameron/GoWebFrameWire/rollout"
	"github.com/monstercameron/GoWebFrameWire/tunnel"
	wire "github.com/monstercameron/GoWebFrameWire/wire"
)

func TestRetirementCrossesRoutedConnection(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	const name = "/feed.Feed/Publish"
	var expired atomic.Bool
	var writes, requests atomic.Int32
	cutoff := time.Unix(100, 0)
	window, err := rollout.New("current", cutoff, "prior")
	if err != nil {
		t.Fatal(err)
	}
	service, err := window.WrapGRPC(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
			return
		}
		writes.Add(1)
		w.Header().Set("Content-Type", "application/grpc")
		w.Header().Add("Trailer", "Grpc-Status")
		if _, err := w.Write(b); err != nil {
			t.Error(err)
		}
		w.Header().Set("Grpc-Status", "0")
	}), func() time.Time {
		if expired.Load() {
			return cutoff
		}
		return cutoff.Add(-time.Second)
	})
	if err != nil {
		t.Fatal(err)
	}
	backend := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer delegation" {
			http.Error(w, "denied", 401)
			return
		}
		requests.Add(1)
		service.ServeHTTP(w, r)
	}))
	backend.EnableHTTP2 = true
	backend.StartTLS()
	t.Cleanup(backend.Close)
	roots := x509.NewCertPool()
	roots.AddCert(backend.Certificate())
	s, err := wire.New(wire.WithAuthenticator("wire-test", testAuthenticator{}), wire.WithTunnel(tunnel.Config{
		Routes: map[string]string{name: backend.URL}, TLSConfig: &tls.Config{RootCAs: roots},
		Authorize: func(context.Context, identity.Principal, string, grpcws.Metadata) identity.Outcome {
			return identity.Allow()
		},
		Delegate: func(context.Context, identity.Principal, string, time.Time) (string, error) { return "delegation", nil },
	}))
	if err != nil {
		t.Fatal(err)
	}
	h := s.Wrap(http.NotFoundHandler())
	front := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.Header.Set("Cookie", "session=test")
		h.ServeHTTP(w, r)
	}))
	t.Cleanup(front.Close)
	client, err := grpcws.Dial(ctx, "ws"+strings.TrimPrefix(front.URL, "http")+"/_fw/grpc-ws", grpcws.WithOrigin(front.URL), grpcws.WithBuildVersion("prior"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = client.Close() }()
	invoke := func() error {
		_, err := grpcws.Unary(ctx, client, name, "publish", grpcws.StringCodec{}, grpcws.StringCodec{})
		return err
	}
	if err := invoke(); err != nil {
		t.Fatal(err)
	}
	revoked, _ := testAuthenticator{}.Authenticate(ctx, identity.Credential{}, "")
	expired.Store(true)
	for range 2 {
		var reload *grpcws.ReloadRequiredError
		if err := invoke(); !errors.As(err, &reload) || reload.ServerBuild != "current" || reload.ClientBuild != "prior" {
			t.Fatalf("got %v, want typed reload from prior to current", err)
		}
	}
	if requests.Load() != 2 || writes.Load() != 1 {
		t.Errorf("requests=%d, writes=%d, want two service requests and one write", requests.Load(), writes.Load())
	}
	(&wire.Server{}).RevokeSession("any", 1) // no tunnel: must not panic
	s.RevokeSession(revoked.GrantID, revoked.Revision)
	if err := invoke(); err == nil {
		t.Error("call succeeded on a tunnel whose session the server revoked")
	}
	if requests.Load() != 2 {
		t.Errorf("requests after revocation = %d, want still 2", requests.Load())
	}
	if err := s.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
}
