//go:build !js || !wasm

package wire_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/monstercameron/GoWebFrameWire/identity"
	wire "github.com/monstercameron/GoWebFrameWire/wire"
)

// The application owns issuance and the authoritative records. Only the
// opaque credential crosses the network. Keep this fixture immutable while
// serving requests, just as a database adapter would return a snapshot.
type opaqueGrants map[[32]byte]identity.Principal

func (g opaqueGrants) Authenticate(_ context.Context, c identity.Credential, audience string) (identity.Principal, identity.Outcome) {
	if g == nil {
		return identity.Principal{}, identity.Unavailable()
	}
	scheme, token, ok := strings.Cut(c.Header().Get("Authorization"), " ")
	if !ok || !strings.EqualFold(scheme, "Bearer") || token == "" {
		return identity.Principal{}, identity.Unauthenticated()
	}
	p, found := g[sha256.Sum256([]byte(token))]
	if !found || p.Issuer != "feed-issuer" || p.Audience != audience || !time.Now().Before(p.ExpiresAt) {
		return identity.Principal{}, identity.Unauthenticated()
	}
	return p, identity.Allow()
}

func TestWorkerBearerAtProtectedReceiver(t *testing.T) {
	const audience = "https://writer.internal.example.test/rpc"
	grants := make(opaqueGrants)
	issue := func(subject, target, scope string, expiry time.Time) string {
		token := rand.Text()
		grants[sha256.Sum256([]byte(token))] = identity.Principal{
			Subject: subject, Issuer: "feed-issuer", Audience: target, Tenant: "tenant-a",
			Scopes: []string{scope}, GrantID: rand.Text(), Revision: 7, ExpiresAt: expiry,
		}
		return token
	}
	expiry := time.Now().Add(time.Minute)
	worker := issue("feed-worker", audience, "publish", expiry)
	reader := issue("feed-worker", audience, "read", expiry)
	user := issue("reader", audience, "publish", expiry)
	browser := issue("reader", "https://feed.example.test", "publish", expiry)
	expired := issue("feed-worker", audience, "publish", time.Now().Add(-time.Minute))
	op, err := identity.NewOperation("feed.publish")
	if err != nil {
		t.Fatal(err)
	}
	var logs bytes.Buffer
	server, err := wire.New(
		wire.WithLogger(slog.New(slog.NewJSONHandler(&logs, nil))),
		wire.WithAuthenticator(audience, grants),
		wire.WithOperation(op, func(_ context.Context, p identity.Principal) identity.Outcome {
			if p.Subject != "feed-worker" || !slices.Contains(p.Scopes, "publish") {
				return identity.Deny("")
			}
			return identity.Allow()
		}),
	)
	if err != nil {
		t.Fatal(err)
	}
	want := grants[sha256.Sum256([]byte(worker))]
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := server.Shutdown(ctx); err != nil {
			t.Fatal(err)
		}
		// Shutdown joins the diagnostic worker before we inspect its buffer.
		if logs.Len() == 0 {
			t.Error("missing access logs")
		}
		for _, secret := range []string{worker, reader, user, browser, expired, want.GrantID, "untrusted"} {
			if strings.Contains(logs.String(), secret) {
				t.Error("access log contained a credential or grant")
			}
		}
	})
	protected, err := server.Protect(op, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p, ok := identity.From(r.Context())
		if !ok || p.GrantID != want.GrantID || p.Tenant != want.Tenant || p.Revision != want.Revision || p.Audience != audience || !p.ExpiresAt.Equal(expiry) {
			t.Error("handler did not receive the verified service grant")
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	if err != nil {
		t.Fatal(err)
	}
	peer := httptest.NewTLSServer(server.Wrap(protected))
	defer peer.Close()
	for _, tc := range []struct {
		name, token string
		cookie      bool
		want        int
	}{
		{"service grant", worker, false, 204},
		{"insufficient scope", reader, false, 403},
		{"user cannot impersonate service", user, false, 403},
		{"wrong audience", browser, false, 401},
		{"expired service grant", expired, false, 401},
		{"unknown token", rand.Text(), false, 401},
		{"ambiguous credentials", worker, true, 401},
		{"serialized authority alone", "", false, 401},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Every body claims worker authority. The receiver trusts only the
			// credential it verified against its own configured audience.
			req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, peer.URL, strings.NewReader(`{"Subject":"feed-worker","Scopes":["publish"]}`))
			if err != nil {
				t.Fatal(err)
			}
			if tc.token != "" {
				req.Header.Set("Authorization", "Bearer "+tc.token)
			}
			if tc.cookie {
				req.AddCookie(&http.Cookie{Name: "session", Value: "untrusted"})
			}
			res, err := peer.Client().Do(req)
			if err != nil {
				t.Fatal(err)
			}
			defer res.Body.Close()
			body, err := io.ReadAll(res.Body)
			if err != nil {
				t.Fatal(err)
			}
			if res.StatusCode != tc.want {
				t.Errorf("status = %d, want %d", res.StatusCode, tc.want)
			}
			if tc.token != "" && bytes.Contains(body, []byte(tc.token)) {
				t.Error("response leaked a bearer credential")
			}
		})
	}
}
