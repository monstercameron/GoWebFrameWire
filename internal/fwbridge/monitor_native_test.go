//go:build !js || !wasm

package fwbridge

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

	"github.com/monstercameron/GoWebFrameWire/identity"
	"github.com/monstercameron/GoWebFrameWire/operator"
	"github.com/monstercameron/GoWebFrameWire/render"
	wire "github.com/monstercameron/GoWebFrameWire/wire"
)

func TestStatusReadsScopedOperatorMonitorOverTLS(t *testing.T) {
	principal := identity.Principal{
		Subject: "operator-1", ClientID: "console", Tenant: "tenant-1", Issuer: "issuer-1",
		Scopes: []string{"operator:read"}, Audience: "web-app", Revision: 1,
		ExpiresAt: time.Now().Add(time.Hour),
	}
	var currentRevision atomic.Uint64
	currentRevision.Store(1)
	auth := monitorAuthenticator{principal: principal, token: "monitor-secret"}
	op, err := identity.NewOperation("operator.status.read")
	if err != nil {
		t.Fatal(err)
	}
	admission, err := render.New(render.Route{Pattern: "GET /", MaxInFlight: 1})
	if err != nil {
		t.Fatal(err)
	}
	server, err := wire.New(
		wire.WithAuthenticator("web-app", auth),
		wire.WithOperation(op, func(context.Context, identity.Principal) identity.Outcome { return identity.Allow() }),
	)
	if err != nil {
		t.Fatal(err)
	}
	monitor, err := operator.New(server, operator.Config{
		ApplicationID: "feed-a",
		Operation:     op,
		Access: func(_ context.Context, p identity.Principal, app string) identity.Outcome {
			if app != "feed-a" || p.Tenant != "tenant-1" || p.Delegated {
				return identity.Deny("")
			}
			for _, scope := range p.Scopes {
				if scope == "operator:read" {
					return identity.Allow()
				}
			}
			return identity.Deny("")
		},
		Revision: func(context.Context, identity.Principal) (uint64, error) {
			return currentRevision.Load(), nil
		},
		Render: admission,
	})
	if err != nil {
		t.Fatal(err)
	}
	release, err := admission.Acquire(t.Context(), "GET /")
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	httpServer := httptest.NewTLSServer(monitor.Handler())
	defer httpServer.Close()
	client := httpServer.Client()
	cfg := StatusConfig{
		URL: httpServer.URL, BearerToken: "monitor-secret", ApplicationID: "feed-a",
		Timeout: time.Second, Client: client,
	}

	snapshot, err := Status(context.Background(), cfg)
	if err != nil {
		t.Fatalf("Status() error = %v, want authorized monitor snapshot", err)
	}
	if snapshot.ApplicationID != "feed-a" || !snapshot.Ready || snapshot.Render == nil {
		t.Fatalf("snapshot = %+v, want ready feed-a status with render pressure", snapshot)
	}
	if snapshot.Render.Active != 1 || snapshot.Render.Admitted != 1 || snapshot.Render.TotalWait < 0 {
		t.Errorf("got render pressure %+v, want one active admission", snapshot.Render)
	}
	if snapshot.RPC != nil {
		t.Errorf("RPC snapshot = %+v, want omitted when no registry is configured", snapshot.RPC)
	}

	wrongApp := cfg
	wrongApp.ApplicationID = "feed-b"
	if _, err := Status(context.Background(), wrongApp); !errors.Is(err, ErrStatusResponse) {
		t.Errorf("wrong application Status() error = %v, want ErrStatusResponse", err)
	} else if strings.Contains(err.Error(), "monitor-secret") || strings.Contains(err.Error(), httpServer.URL) {
		t.Errorf("wrong application error leaked private details: %v", err)
	}

	currentRevision.Store(2)
	if _, err := Status(context.Background(), cfg); !errors.Is(err, ErrStatusRequest) {
		t.Errorf("stale revision Status() error = %v, want ErrStatusRequest", err)
	} else if strings.Contains(err.Error(), "monitor-secret") || strings.Contains(err.Error(), httpServer.URL) {
		t.Errorf("stale revision error leaked private details: %v", err)
	}

	unauthorized, err := http.NewRequest(http.MethodGet, httpServer.URL, nil)
	if err != nil {
		t.Fatal(err)
	}
	response, err := client.Do(unauthorized)
	if err != nil {
		t.Fatalf("unauthenticated request error = %v", err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusUnauthorized {
		t.Errorf("unauthenticated status = %d, want %d", response.StatusCode, http.StatusUnauthorized)
	}
	body, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatalf("read unauthorized response: %v", err)
	}
	if strings.Contains(string(body), "monitor-secret") || strings.Contains(string(body), "provider secret") || strings.Contains(response.Header.Get("Set-Cookie"), "monitor-secret") {
		t.Errorf("unauthorized response leaked private details: body %q, headers %v", body, response.Header)
	}
}

type monitorAuthenticator struct {
	principal identity.Principal
	token     string
}

func (a monitorAuthenticator) Authenticate(_ context.Context, credential identity.Credential, audience string) (identity.Principal, identity.Outcome) {
	if audience != a.principal.Audience || credential.Header().Get("Authorization") != "Bearer "+a.token {
		return identity.Principal{}, identity.Unauthenticated()
	}
	return a.principal, identity.Allow()
}
