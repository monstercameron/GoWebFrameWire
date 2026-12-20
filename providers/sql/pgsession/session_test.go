package pgsession

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	"github.com/monstercameron/GoWebFrameWerks/auth"
	"github.com/monstercameron/GoWebFrameWire/identity"
	"github.com/monstercameron/GoWebFrameWire/providers/sql/postgres"
	wiresession "github.com/monstercameron/GoWebFrameWire/session"
)

type sessionUser struct {
	Subject string `json:"subject"`
}

func TestTwoPoolsShareAndRevokeWerksSession(t *testing.T) {
	dsn := os.Getenv("WIRE_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("WIRE_POSTGRES_DSN is not set")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	admin, err := postgres.Open(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = admin.Close() })
	var random [8]byte
	if _, err := rand.Read(random[:]); err != nil {
		t.Fatal(err)
	}
	schema := "wire_session_test_" + hex.EncodeToString(random[:])
	if _, err := admin.ExecContext(ctx, "CREATE SCHEMA "+schema); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = admin.ExecContext(context.Background(), "DROP SCHEMA "+schema+" CASCADE")
	})

	poolA, err := postgres.Open(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	poolB, err := postgres.Open(ctx, dsn)
	if err != nil {
		_ = poolA.Close()
		t.Fatal(err)
	}
	for _, pool := range []*sql.DB{poolA, poolB} {
		pool.SetMaxOpenConns(1)
		pool.SetMaxIdleConns(1)
		if _, err := pool.ExecContext(ctx, "SET search_path TO "+schema); err != nil {
			_ = poolA.Close()
			_ = poolB.Close()
			t.Fatal(err)
		}
	}
	t.Cleanup(func() {
		_ = poolA.Close()
		_ = poolB.Close()
	})
	if _, err := poolA.ExecContext(ctx, Schema); err != nil {
		t.Fatal(err)
	}

	storeA, err := New[sessionUser](poolA, "web-app")
	if err != nil {
		t.Fatal(err)
	}
	storeB, err := New[sessionUser](poolB, "web-app")
	if err != nil {
		t.Fatal(err)
	}
	otherDeployment, err := New[sessionUser](poolB, "another-app")
	if err != nil {
		t.Fatal(err)
	}
	codecA := newCodec(t, storeA)
	codecB := newCodec(t, storeB)
	mapper := func(sess auth.Session[sessionUser]) (identity.Principal, error) {
		return identity.Principal{Subject: sess.User.Subject, ExpiresAt: sess.ExpiresAt}, nil
	}
	adapterA, err := wiresession.New(codecA, storeA, "fw_session", "web-app", mapper)
	if err != nil {
		t.Fatal(err)
	}
	adapterB, err := wiresession.New(codecB, storeB, "fw_session", "web-app", mapper)
	if err != nil {
		t.Fatal(err)
	}
	issued := httptest.NewRecorder()
	sess := auth.Session[sessionUser]{ID: "session-opaque-id", User: sessionUser{Subject: "alice"}, ExpiresAt: time.Now().Add(time.Hour)}
	if err := adapterA.Issue(ctx, issued, sess); err != nil {
		t.Fatal(err)
	}
	if _, ok, err := otherDeployment.Get(ctx, sess.ID); err != nil || ok {
		t.Fatalf("session in another deployment got (%v, %v), want (false, nil)", ok, err)
	}
	var storedHash, storedUser []byte
	if err := poolB.QueryRowContext(ctx, `SELECT session_hash, user_payload FROM wire_sessions WHERE deployment_id = $1`, "web-app").Scan(&storedHash, &storedUser); err != nil {
		t.Fatal(err)
	}
	wantHash := sha256.Sum256([]byte(sess.ID))
	if !bytes.Equal(storedHash, wantHash[:]) || string(storedUser) != `{"subject":"alice"}` {
		t.Fatalf("stored session fields got (%x, %s), want hashed ID and user projection only", storedHash, storedUser)
	}
	request := credentialRequest(t, issued.Result().Header)
	principal, outcome := adapterB.Authenticate(ctx, request, "web-app")
	if err := outcome.Err(); err != nil || principal.Subject != "alice" {
		t.Fatalf("authentication on pool B got (%+v, %v), want alice and nil", principal, err)
	}
	changed := sess
	changed.User.Subject = "mallory"
	if err := storeB.Put(ctx, changed); !errors.Is(err, auth.ErrSessionRevoked) {
		t.Fatalf("live session rebound to another user: %v", err)
	}
	rotated := sess
	rotated.ID = "new-session-opaque-id"
	req := httptest.NewRequest(http.MethodPost, "/rotate", nil)
	req.Header = request.Header()
	next := httptest.NewRecorder()
	if err := adapterA.Rotate(ctx, next, req, rotated); err != nil {
		t.Fatal(err)
	}
	if _, outcome := adapterB.Authenticate(ctx, request, "web-app"); httpStatus(outcome.Err()) != http.StatusUnauthorized {
		t.Fatal("old session still usable on B after rotation")
	}
	request = credentialRequest(t, next.Result().Header)
	if principal, outcome := adapterB.Authenticate(ctx, request, "web-app"); outcome.Err() != nil || principal.Subject != "alice" {
		t.Fatalf("rotated session on B got %v", outcome.Err())
	}
	sess = rotated
	if err := codecA.Revoke(ctx, sess.ID); err != nil {
		t.Fatal(err)
	}
	_, outcome = adapterB.Authenticate(ctx, request, "web-app")
	if outcome.Err() == nil || httpStatus(outcome.Err()) != http.StatusUnauthorized {
		t.Fatalf("authentication after revoke got %v, want unauthorized", outcome.Err())
	}
	if err := storeA.Put(ctx, sess); !errors.Is(err, auth.ErrSessionRevoked) {
		t.Fatalf("Put revoked session got %v, want ErrSessionRevoked", err)
	}

	if n, err := storeB.Prune(ctx, 1); err != nil || n != 0 {
		t.Fatalf("pruned live revocations: %d, %v", n, err)
	}
	if _, err := poolA.ExecContext(ctx, "UPDATE wire_sessions SET expires_at = now() - interval '1 minute'"); err != nil {
		t.Fatal(err)
	}
	// Rotation leaves two tombstones. Each batch must select its keys once,
	// even if PostgreSQL chooses a nested-loop join for the delete.
	for batch, want := range []int64{1, 1, 0} {
		if n, err := storeB.Prune(ctx, 1); err != nil || n != want {
			t.Fatalf("batch %d pruned %d, %v, want %d expired sessions", batch, n, err, want)
		}
	}

	closedPool, err := postgres.Open(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := closedPool.ExecContext(ctx, "SET search_path TO "+schema); err != nil {
		_ = closedPool.Close()
		t.Fatal(err)
	}
	failedStore, err := New[sessionUser](closedPool, "web-app")
	if err != nil {
		_ = closedPool.Close()
		t.Fatal(err)
	}
	if err := closedPool.Close(); err != nil {
		t.Fatal(err)
	}
	failedCodec := newCodec(t, failedStore)
	failedAdapter, err := wiresession.New(failedCodec, failedStore, "fw_session", "web-app", mapper)
	if err != nil {
		t.Fatal(err)
	}
	_, outcome = failedAdapter.Authenticate(ctx, request, "web-app")
	if outcome.Err() == nil || httpStatus(outcome.Err()) != http.StatusServiceUnavailable {
		t.Fatalf("authentication with failed DB got %v, want unavailable", outcome.Err())
	}
}

func newCodec(t *testing.T, store auth.SessionStore[sessionUser]) *auth.CookieCodec[sessionUser] {
	t.Helper()
	codec, err := auth.NewCookieCodec[sessionUser](auth.CookieConfig{
		Name: "fw_session", Secret: []byte("test-only secret with at least 32 bytes"), InsecureHTTP: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	codec.WithSessionStore(store)
	return codec
}

func credentialRequest(t *testing.T, header http.Header) identity.Credential {
	t.Helper()
	cookie := header.Get("Set-Cookie")
	if cookie == "" {
		t.Fatal("session issue did not set a cookie")
	}
	parsed, err := http.ParseSetCookie(cookie)
	if err != nil {
		t.Fatal(err)
	}
	requestHeader := make(http.Header)
	requestHeader.Set("Cookie", parsed.Name+"="+parsed.Value)
	credential, err := identity.NewCredential(requestHeader)
	if err != nil {
		t.Fatal(err)
	}
	return credential
}

func httpStatus(err error) int {
	var status interface{ HTTPStatus() int }
	if errors.As(err, &status) {
		return status.HTTPStatus()
	}
	return 0
}
