//go:build !js || !wasm

package console

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/monstercameron/GoWebFrameWerks/rpc"
	"github.com/monstercameron/GoWebFrameWerks/rx"
	"github.com/monstercameron/GoWebFrameWire/identity"
	"github.com/monstercameron/GoWebFrameWire/operator"
	wire "github.com/monstercameron/GoWebFrameWire/wire"
)

type liveCredentialKey struct{}

type liveAuthenticator struct {
	seen chan string
}

func (a liveAuthenticator) Authenticate(_ context.Context, credential identity.Credential, _ string) (identity.Principal, identity.Outcome) {
	select {
	case a.seen <- credential.Header().Get("Authorization"):
	default:
	}
	return identity.Principal{
		Subject: "operator-1", ClientID: "console", Tenant: "tenant-1", Issuer: "issuer-1",
		Scopes: []string{"operator:read"}, Audience: "web-app", Revision: 1, ExpiresAt: time.Now().Add(time.Hour),
	}, identity.Allow()
}

func TestOwnerDisposalClearsBeforeReturning(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, owner := rx.NewRootContext(t.Context())
		ctx = rpc.WithTransport(ctx, func(_ context.Context, _ string, _ rpc.ProcedureKind, _ rpc.Codec, _, out any) error {
			out.(*rpc.StreamFeed).Message([]byte(`{"application_id":"feed-a"}`))
			return nil
		})
		s := LiveSnapshot(ctx, "feed-a")
		if s.Peek() == nil {
			t.Fatal("missing initial status")
		}
		owner.Dispose()
		if s.Peek() != nil {
			t.Fatal("operator data still visible when owner disposal returned")
		}
	})
}

func TestLiveSnapshotUsesTypedStreamPreservesContextAndOwnerCleanup(t *testing.T) {
	_, srv, ended, seenCredential := liveConsoleServer(t, func(context.Context) uint64 { return 1 })
	ctx, owner := rx.NewRootContext(t.Context())
	ctx = context.WithValue(ctx, liveCredentialKey{}, "Bearer caller-token")
	client := rpc.NewClient(rpc.WithClientInterceptor(func(ctx context.Context, req *rpc.ClientRequest, next rpc.ClientInvoker) (*rpc.ClientResponse, error) {
		req.Headers["Authorization"] = ctx.Value(liveCredentialKey{}).(string)
		return next(ctx, req)
	}))
	ctx = rpc.WithClient(rpc.WithBaseURL(ctx, srv.URL), client)
	snapshot := LiveSnapshot(ctx, "feed-a")
	t.Cleanup(owner.Dispose)

	select {
	case got := <-seenCredential:
		if got != "Bearer caller-token" {
			t.Fatalf("Authorization = %q, want caller credential", got)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("server did not receive the typed stream request")
	}
	waitLiveSnapshot(t, snapshot, func(s *operator.Snapshot) bool {
		return s != nil && s.ApplicationID == "feed-a" && s.Subscribers == 1
	})

	owner.Dispose()
	select {
	case <-ended:
	case <-time.After(5 * time.Second):
		t.Fatal("monitor stream did not stop after owner disposal")
	}
	waitLiveSnapshot(t, snapshot, func(s *operator.Snapshot) bool { return s == nil })
	if got := snapshot.Peek(); got != nil {
		t.Fatalf("snapshot after owner disposal = %+v, want nil", got)
	}
}

func TestLiveSnapshotRevocationClearsAndStops(t *testing.T) {
	var revision atomic.Uint64
	revision.Store(1)
	_, srv, ended, _ := liveConsoleServer(t, func(context.Context) uint64 { return revision.Load() })
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	ctx = rpc.WithClient(rpc.WithBaseURL(ctx, srv.URL), rpc.NewClient(rpc.WithClientInterceptor(func(ctx context.Context, req *rpc.ClientRequest, next rpc.ClientInvoker) (*rpc.ClientResponse, error) {
		req.Headers["Authorization"] = "Bearer caller-token"
		return next(ctx, req)
	})))
	snapshot := LiveSnapshot(ctx, "feed-a")
	waitLiveSnapshot(t, snapshot, func(s *operator.Snapshot) bool { return s != nil && s.ApplicationID == "feed-a" })

	revision.Store(2)
	select {
	case <-ended:
	case <-ctx.Done():
		t.Fatal("revoked monitor stream did not stop")
	}
	waitLiveSnapshot(t, snapshot, func(s *operator.Snapshot) bool { return s == nil })
	if got := snapshot.Peek(); got != nil {
		t.Fatalf("snapshot after revocation = %+v, want nil", got)
	}
}

func TestLiveSnapshotRejectsWrongApplicationAndContextCancellationClears(t *testing.T) {
	t.Run("wrong application", func(t *testing.T) {
		_, srv, ended, _ := liveConsoleServer(t, func(context.Context) uint64 { return 1 })
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		ctx = liveClientContext(ctx, srv.URL)
		snapshot := LiveSnapshot(ctx, "feed-b")
		select {
		case <-ended:
		case <-ctx.Done():
			t.Fatal("wrong-application stream did not stop")
		}
		waitLiveSnapshot(t, snapshot, func(s *operator.Snapshot) bool { return s == nil })
		if got := snapshot.Peek(); got != nil {
			t.Fatalf("snapshot for wrong application = %+v, want nil", got)
		}
	})

	t.Run("context cancellation", func(t *testing.T) {
		_, srv, ended, _ := liveConsoleServer(t, func(context.Context) uint64 { return 1 })
		ctx, cancel := context.WithCancel(t.Context())
		ctx = liveClientContext(ctx, srv.URL)
		snapshot := LiveSnapshot(ctx, "feed-a")
		waitLiveSnapshot(t, snapshot, func(s *operator.Snapshot) bool { return s != nil })
		cancel()
		select {
		case <-ended:
		case <-time.After(5 * time.Second):
			t.Fatal("monitor stream did not stop after context cancellation")
		}
		waitLiveSnapshot(t, snapshot, func(s *operator.Snapshot) bool { return s == nil })
		if got := snapshot.Peek(); got != nil {
			t.Fatalf("snapshot after context cancellation = %+v, want nil", got)
		}
	})
}

func liveConsoleServer(t *testing.T, revision func(context.Context) uint64) (*operator.Monitor, *httptest.Server, <-chan struct{}, chan string) {
	t.Helper()
	seenCredential := make(chan string, 1)
	op := mustLiveOperation(t)
	server, err := wire.New(
		wire.WithAuthenticator("web-app", liveAuthenticator{seen: seenCredential}),
		wire.WithOperation(op, func(context.Context, identity.Principal) identity.Outcome { return identity.Allow() }),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		if err := server.Shutdown(ctx); err != nil {
			t.Errorf("server shutdown: %v", err)
		}
	})
	monitor, err := operator.New(server, operator.Config{
		ApplicationID: "feed-a",
		Operation:     op,
		Access: func(_ context.Context, _ identity.Principal, app string) identity.Outcome {
			if app != "feed-a" {
				return identity.Deny("")
			}
			return identity.Allow()
		},
		Revision: func(ctx context.Context, _ identity.Principal) (uint64, error) { return revision(ctx), nil },
		Interval: time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	ended := make(chan struct{})
	stream := operator.Stream(rpc.NewRegistry())
	mux := http.NewServeMux()
	mux.Handle("/_fw/rpc/"+stream.Name(), http.StripPrefix("/_fw/rpc", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer close(ended)
		monitor.StreamHandler().ServeHTTP(w, r)
	})))
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return monitor, srv, ended, seenCredential
}

func mustLiveOperation(t *testing.T) identity.Operation {
	t.Helper()
	op, err := identity.NewOperation("operator.status.read")
	if err != nil {
		t.Fatal(err)
	}
	return op
}

func liveClientContext(ctx context.Context, baseURL string) context.Context {
	client := rpc.NewClient(rpc.WithClientInterceptor(func(ctx context.Context, req *rpc.ClientRequest, next rpc.ClientInvoker) (*rpc.ClientResponse, error) {
		req.Headers["Authorization"] = "Bearer caller-token"
		return next(ctx, req)
	}))
	return rpc.WithClient(rpc.WithBaseURL(ctx, baseURL), client)
}

func waitLiveSnapshot(t *testing.T, snapshot *rx.Signal[*operator.Snapshot], ready func(*operator.Snapshot) bool) {
	t.Helper()
	deadline := time.NewTimer(5 * time.Second)
	defer deadline.Stop()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		if got := snapshot.Peek(); ready(got) {
			return
		}
		select {
		case <-ticker.C:
		case <-deadline.C:
			t.Fatal("timed out waiting for live snapshot")
		}
	}
}
