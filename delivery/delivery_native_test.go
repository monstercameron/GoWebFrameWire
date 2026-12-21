//go:build !js || !wasm

package delivery

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/monstercameron/GoWebFrameWerks/rpc"
	"github.com/monstercameron/GoWebFrameWire/identity"
	"github.com/monstercameron/GoWebFrameWire/internal/authctx"
	wire "github.com/monstercameron/GoWebFrameWire/wire"
)

type verifier struct{}

func (verifier) Authenticate(context.Context, identity.Credential, string) (identity.Principal, identity.Outcome) {
	return identity.Principal{Issuer: "test", Subject: "user-1", Tenant: "tenant-1", Audience: "feed", Revision: 7, ExpiresAt: time.Now().Add(time.Minute)}, identity.Allow()
}

func TestGuardDropsQueuedFramesAfterRevisionChanges(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	checking := make(chan struct{})
	resume := make(chan struct{})
	var checks atomic.Int32
	var revision atomic.Uint64
	revision.Store(7)
	guard, err := New(func(ctx context.Context, p identity.Principal) (uint64, error) {
		if p.Subject != "user-1" {
			return 0, errors.New("wrong subject")
		}
		// First call admits the request. Pause the next check after the first
		// frame has been queued, then revoke before it can be written.
		if checks.Add(1) == 2 {
			close(checking)
			select {
			case <-resume:
			case <-ctx.Done():
				return 0, ctx.Err()
			}
		}
		return revision.Load(), nil
	}, func(context.Context, identity.Principal, *rpc.Call) error { return nil }, 3*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	reg := rpc.NewRegistry()
	stream := rpc.Stream[string, string](reg, "delivery.events")
	s, err := wire.New(wire.WithRegistry(reg), wire.WithAuthenticator("feed", verifier{}), wire.WithStream(stream, func(_ context.Context, _ string, w *rpc.StreamWriter[string]) error {
		if err := w.Send("queued-secret-one"); err != nil {
			return err
		}
		return w.Send("queued-secret-two")
	}, func(context.Context, identity.Principal) identity.Outcome { return identity.Allow() }))
	if err != nil {
		t.Fatal(err)
	}
	base := s.Binding().HTTPHandler(append(guard.HTTPOptions(), rpc.WithPingInterval(time.Hour))...)
	srv := httptest.NewServer(s.Wrap(base))
	t.Cleanup(srv.Close)
	request := func() *http.Response {
		t.Helper()
		req, err := http.NewRequestWithContext(ctx, "POST", srv.URL+"/_fw/rpc/delivery.events", strings.NewReader(`"resource"`))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer fixture")
		resp, err := srv.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		return resp
	}
	resp := request()
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Fatalf("stream status=%d, want 200", resp.StatusCode)
	}
	select {
	case <-checking:
	case <-ctx.Done():
		t.Fatal("queued frame not checked")
	}
	revision.Store(8)
	close(resume)
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	if got := string(body); !strings.Contains(got, `"code":"stream_denied"`) || strings.Contains(got, "queued-secret") {
		t.Fatalf("SSE body=%q, want denial without protected data", got)
	}
	again := request()
	defer again.Body.Close()
	if again.StatusCode != http.StatusUnauthorized {
		t.Fatalf("revoked status=%d, want 401", again.StatusCode)
	}
}

func TestGuardFailsClosed(t *testing.T) {
	principal := identity.Principal{Subject: "user-1", Tenant: "tenant-1", Revision: 4, ExpiresAt: time.Now().Add(time.Minute)}
	cases := []struct {
		name     string
		revision RevisionFunc
		resource ResourceFunc
		wantErr  bool
	}{
		{"revision mismatch", func(context.Context, identity.Principal) (uint64, error) { return 5, nil }, func(context.Context, identity.Principal, *rpc.Call) error { return nil }, true},
		{"revision provider failure", func(context.Context, identity.Principal) (uint64, error) { return 0, errors.New("offline") }, func(context.Context, identity.Principal, *rpc.Call) error { return nil }, true},
		{"resource denial", func(context.Context, identity.Principal) (uint64, error) { return 4, nil }, func(context.Context, identity.Principal, *rpc.Call) error { return errors.New("denied") }, true},
		{"allow", func(context.Context, identity.Principal) (uint64, error) { return 4, nil }, func(context.Context, identity.Principal, *rpc.Call) error { return nil }, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			g, err := New(tc.revision, tc.resource, time.Second)
			if err != nil {
				t.Fatal(err)
			}
			ctx := authctx.With(context.Background(), principal)
			err = g.check(ctx, &rpc.Call{Name: "events"})
			if (err != nil) != tc.wantErr {
				t.Fatalf("DeliveryCheck error = %v, wantErr %v", err, tc.wantErr)
			}
		})
	}
	if _, err := New(nil, func(context.Context, identity.Principal, *rpc.Call) error { return nil }, 0); err == nil {
		t.Fatal("New with missing revision provider returned nil error")
	}
}

func TestGuardRejectsExpiredIdentity(t *testing.T) {
	g, err := New(
		func(_ context.Context, p identity.Principal) (uint64, error) { return p.Revision, nil },
		func(context.Context, identity.Principal, *rpc.Call) error { return nil },
		time.Second,
	)
	if err != nil {
		t.Fatal(err)
	}
	p := identity.Principal{Subject: "user-1", Tenant: "tenant-1", Revision: 1, ExpiresAt: time.Now().Add(-time.Second)}
	if err := g.check(authctx.With(context.Background(), p), &rpc.Call{Name: "events"}); err == nil {
		t.Fatal("DeliveryCheck accepted an expired identity")
	}
}
