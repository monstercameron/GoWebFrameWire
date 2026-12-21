package authlifecycle_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/monstercameron/GoWebFrameWerks/auth"
	"github.com/monstercameron/GoWebFrameWire/identity"
	"github.com/monstercameron/GoWebFrameWire/session"
)

type user struct {
	Subject string
	Issuer  string
}

type postgresSessions struct {
	db *sql.DB
}

func (s *postgresSessions) Get(ctx context.Context, id string) (auth.Session[user], bool, error) {
	var raw []byte
	err := s.db.QueryRowContext(ctx, `SELECT session_json FROM wire_auth_test_sessions WHERE id = $1 AND expires_at > now() AND NOT revoked`, id).Scan(&raw)
	if errors.Is(err, sql.ErrNoRows) {
		return auth.Session[user]{}, false, nil
	}
	if err != nil {
		return auth.Session[user]{}, false, err
	}
	var value auth.Session[user]
	if err := json.Unmarshal(raw, &value); err != nil {
		return auth.Session[user]{}, false, err
	}
	return value, true, nil
}

func (s *postgresSessions) Put(ctx context.Context, value auth.Session[user]) error {
	raw, err := json.Marshal(value)
	if err != nil {
		return err
	}
	_, err = s.db.ExecContext(ctx, `INSERT INTO wire_auth_test_sessions(id, session_json, expires_at, revoked) VALUES($1, $2, $3, false) ON CONFLICT(id) DO UPDATE SET session_json = EXCLUDED.session_json, expires_at = EXCLUDED.expires_at, revoked = false`, value.ID, raw, value.ExpiresAt)
	return err
}

func (s *postgresSessions) Delete(ctx context.Context, id string) error {
	_, err := s.db.ExecContext(ctx, `UPDATE wire_auth_test_sessions SET revoked = true WHERE id = $1`, id)
	return err
}

func newAdapter(t *testing.T, store *postgresSessions, secret, previous []byte, audience string) *session.Adapter[user] {
	t.Helper()
	config := auth.CookieConfig{Secret: secret}
	if previous != nil {
		config.PreviousSecrets = [][]byte{previous}
	}
	codec, err := auth.NewCookieCodec[user](config)
	if err != nil {
		t.Fatal(err)
	}
	adapter, err := session.New(codec, store, "fw_session", audience, func(value auth.Session[user]) (identity.Principal, error) {
		return identity.Principal{Subject: value.User.Subject, Issuer: value.User.Issuer, ExpiresAt: value.ExpiresAt}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return adapter
}

func TestPostgresTwoInstanceSessionLifecycle(t *testing.T) {
	dsn := os.Getenv("WIRE_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("WIRE_POSTGRES_DSN is required for PostgreSQL auth lifecycle integration")
	}
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := db.PingContext(ctx); err != nil {
		t.Fatalf("connect PostgreSQL: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS wire_auth_test_sessions (id text PRIMARY KEY, session_json jsonb NOT NULL, expires_at timestamptz NOT NULL, revoked boolean NOT NULL)`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS wire_auth_test_challenges (id text PRIMARY KEY, expires_at timestamptz NOT NULL, consumed boolean NOT NULL DEFAULT false)`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS wire_auth_test_refresh (token text PRIMARY KEY, family text NOT NULL, consumed boolean NOT NULL DEFAULT false)`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS wire_auth_test_families (family text PRIMARY KEY, revoked boolean NOT NULL DEFAULT false)`); err != nil {
		t.Fatal(err)
	}
	name := fmt.Sprintf("wire-auth-%d", time.Now().UnixNano())
	t.Cleanup(func() {
		_, _ = db.Exec(`DELETE FROM wire_auth_test_sessions WHERE id LIKE $1`, name+"-%")
		_, _ = db.Exec(`DELETE FROM wire_auth_test_challenges WHERE id LIKE $1`, name+"-%")
		_, _ = db.Exec(`DELETE FROM wire_auth_test_refresh WHERE token LIKE $1`, name+"-%")
		_, _ = db.Exec(`DELETE FROM wire_auth_test_families WHERE family LIKE $1`, name+"-%")
	})

	store := &postgresSessions{db: db}
	oldKey := []byte(strings.Repeat("a", 32))
	newKey := []byte(strings.Repeat("b", 32))
	a := newAdapter(t, store, oldKey, newKey, "https://app.example.test")
	b := newAdapter(t, store, newKey, oldKey, "https://app.example.test")
	sess := auth.Session[user]{ID: name + "-session-a", User: user{Subject: "alice", Issuer: "https://issuer.example.test"}, ExpiresAt: time.Now().Add(time.Hour)}
	issued := httptest.NewRecorder()
	if err := a.Issue(ctx, issued, sess); err != nil {
		t.Fatalf("issue on A: %v", err)
	}
	oldRequest := cookieRequest(t, issued)
	oldCredential, err := identity.NewCredential(oldRequest.Header)
	if err != nil {
		t.Fatal(err)
	}
	principal, outcome := b.Authenticate(ctx, oldCredential, "https://app.example.test")
	if err := outcome.Err(); err != nil || principal.Issuer != "https://issuer.example.test" || principal.Audience != "https://app.example.test" {
		t.Fatalf("instance B principal/outcome = (%+v, %v), want issuer and exact audience", principal, err)
	}
	if _, outcome := b.Authenticate(ctx, oldCredential, "https://app.example.test/other"); outcome.Err() == nil || httpStatus(outcome.Err()) != http.StatusUnauthorized {
		t.Fatalf("wrong audience outcome = %v, want 401", outcome.Err())
	}

	rotated := httptest.NewRecorder()
	next := auth.Session[user]{ID: name + "-session-b", User: sess.User, ExpiresAt: time.Now().Add(time.Hour)}
	if err := b.Rotate(ctx, rotated, oldRequest, next); err != nil {
		t.Fatalf("rotate on B: %v", err)
	}
	if _, outcome := a.Authenticate(ctx, oldCredential, "https://app.example.test"); outcome.Err() == nil {
		t.Fatal("instance A accepted the session revoked by B")
	}
	newCredential, err := identity.NewCredential(cookieRequest(t, rotated).Header)
	if err != nil {
		t.Fatal(err)
	}
	if _, outcome := a.Authenticate(ctx, newCredential, "https://app.example.test"); outcome.Err() != nil {
		t.Fatalf("instance A rejected new rotated session: %v", outcome.Err())
	}

	expired := auth.Session[user]{ID: name + "-expired", User: sess.User, ExpiresAt: time.Now().Add(-time.Minute)}
	if err := store.Put(ctx, expired); err != nil {
		t.Fatal(err)
	}
	if _, ok, err := store.Get(ctx, expired.ID); err != nil || ok {
		t.Fatalf("expired database session = (ok %v, err %v), want unavailable", ok, err)
	}
	expiredCodec, err := auth.NewCookieCodec[user](auth.CookieConfig{Secret: oldKey})
	if err != nil {
		t.Fatal(err)
	}
	expiredToken, err := expiredCodec.Encode(expired)
	if err != nil {
		t.Fatal(err)
	}
	expiredCredential, err := identity.NewCredential(http.Header{"Cookie": {"fw_session=" + expiredToken}})
	if err != nil {
		t.Fatal(err)
	}
	if _, outcome := a.Authenticate(ctx, expiredCredential, "https://app.example.test"); outcome.Err() == nil || httpStatus(outcome.Err()) != http.StatusUnauthorized {
		t.Fatalf("expired cookie outcome = %v, want 401", outcome.Err())
	}

	outageDB, err := sql.Open("pgx", "postgres://postgres@127.0.0.1:1/wire_auth_test?sslmode=disable&connect_timeout=1")
	if err != nil {
		t.Fatal(err)
	}
	defer outageDB.Close()
	outageAdapter := newAdapter(t, &postgresSessions{db: outageDB}, oldKey, newKey, "https://app.example.test")
	_, outcome = outageAdapter.Authenticate(ctx, newCredential, "https://app.example.test")
	if outcome.Err() == nil || httpStatus(outcome.Err()) != http.StatusServiceUnavailable || strings.Contains(outcome.Err().Error(), "identity provider unavailable") {
		t.Fatalf("identity store failure = %v, want redacted 503", outcome.Err())
	}

	if _, err := identity.NewCredential(http.Header{"Cookie": {"fw_session=a"}, "Authorization": {"Bearer b"}}); err == nil {
		t.Fatal("ambiguous cookie and bearer credentials were accepted")
	}

	challengeA := postgresLifecycle{db: db}
	challengeB := postgresLifecycle{db: db}
	challengeID := name + "-challenge"
	if err := challengeA.issueChallenge(ctx, challengeID, time.Now().Add(time.Minute)); err != nil {
		t.Fatal(err)
	}
	if !challengeB.consumeChallenge(ctx, challengeID, time.Now()) || challengeA.consumeChallenge(ctx, challengeID, time.Now()) {
		t.Fatal("cross-instance challenge was not consumed exactly once")
	}
	expiredChallenge := name + "-challenge-expired"
	if err := challengeA.issueChallenge(ctx, expiredChallenge, time.Now().Add(-time.Second)); err != nil {
		t.Fatal(err)
	}
	if challengeB.consumeChallenge(ctx, expiredChallenge, time.Now()) {
		t.Fatal("expired challenge was consumed")
	}
	raceChallenge := name + "-challenge-race"
	if err := challengeA.issueChallenge(ctx, raceChallenge, time.Now().Add(time.Minute)); err != nil {
		t.Fatal(err)
	}
	start := make(chan struct{})
	results := make(chan bool, 2)
	for _, instance := range []postgresLifecycle{challengeA, challengeB} {
		go func(instance postgresLifecycle) {
			<-start
			results <- instance.consumeChallenge(ctx, raceChallenge, time.Now())
		}(instance)
	}
	close(start)
	consumed := 0
	for range 2 {
		if <-results {
			consumed++
		}
	}
	if consumed != 1 {
		t.Fatalf("concurrent challenge consumers = %d winners, want 1", consumed)
	}

	family := name + "-family"
	oldRefresh := name + "-refresh-old"
	newRefresh := name + "-refresh-next"
	if err := challengeA.issueRefresh(ctx, oldRefresh, family); err != nil {
		t.Fatal(err)
	}
	if !challengeB.rotateRefresh(ctx, oldRefresh, newRefresh) || challengeA.rotateRefresh(ctx, oldRefresh, name+"-refresh-replay") {
		t.Fatal("refresh credential rotation or replay handling failed")
	}
	if active, err := challengeB.familyActive(ctx, family); err != nil || active {
		t.Fatalf("grant family active after refresh replay = (%v, %v), want revoked", active, err)
	}
}

type postgresLifecycle struct{ db *sql.DB }

func (p postgresLifecycle) issueChallenge(ctx context.Context, id string, expiry time.Time) error {
	_, err := p.db.ExecContext(ctx, `INSERT INTO wire_auth_test_challenges(id, expires_at, consumed) VALUES($1, $2, false)`, id, expiry)
	return err
}

func (p postgresLifecycle) consumeChallenge(ctx context.Context, id string, now time.Time) bool {
	result, err := p.db.ExecContext(ctx, `UPDATE wire_auth_test_challenges SET consumed = true WHERE id = $1 AND expires_at > $2 AND NOT consumed`, id, now)
	if err != nil {
		return false
	}
	rows, err := result.RowsAffected()
	return err == nil && rows == 1
}

func (p postgresLifecycle) issueRefresh(ctx context.Context, token, family string) error {
	tx, err := p.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, `INSERT INTO wire_auth_test_families(family, revoked) VALUES($1, false) ON CONFLICT(family) DO NOTHING`, family); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO wire_auth_test_refresh(token, family, consumed) VALUES($1, $2, false)`, token, family); err != nil {
		return err
	}
	return tx.Commit()
}

func (p postgresLifecycle) rotateRefresh(ctx context.Context, old, next string) bool {
	tx, err := p.db.BeginTx(ctx, nil)
	if err != nil {
		return false
	}
	defer tx.Rollback()
	var family string
	err = tx.QueryRowContext(ctx, `SELECT family FROM wire_auth_test_refresh WHERE token = $1 AND NOT consumed FOR UPDATE`, old).Scan(&family)
	if errors.Is(err, sql.ErrNoRows) {
		var consumedFamily string
		if tx.QueryRowContext(ctx, `SELECT family FROM wire_auth_test_refresh WHERE token = $1 AND consumed`, old).Scan(&consumedFamily) == nil {
			_, _ = tx.ExecContext(ctx, `UPDATE wire_auth_test_families SET revoked = true WHERE family = $1`, consumedFamily)
			_, _ = tx.ExecContext(ctx, `DELETE FROM wire_auth_test_refresh WHERE family = $1`, consumedFamily)
			_ = tx.Commit()
		}
		return false
	}
	if err != nil {
		return false
	}
	var revoked bool
	if err := tx.QueryRowContext(ctx, `SELECT revoked FROM wire_auth_test_families WHERE family = $1 FOR UPDATE`, family).Scan(&revoked); err != nil || revoked {
		return false
	}
	if _, err := tx.ExecContext(ctx, `UPDATE wire_auth_test_refresh SET consumed = true WHERE token = $1`, old); err != nil {
		return false
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO wire_auth_test_refresh(token, family, consumed) VALUES($1, $2, false)`, next, family); err != nil {
		return false
	}
	return tx.Commit() == nil
}

func (p postgresLifecycle) familyActive(ctx context.Context, family string) (bool, error) {
	var revoked bool
	err := p.db.QueryRowContext(ctx, `SELECT revoked FROM wire_auth_test_families WHERE family = $1`, family).Scan(&revoked)
	return err == nil && !revoked, err
}

func cookieRequest(t *testing.T, recorder *httptest.ResponseRecorder) *http.Request {
	t.Helper()
	cookies := recorder.Result().Cookies()
	if len(cookies) != 1 {
		t.Fatalf("cookie count = %d, want 1", len(cookies))
	}
	r := httptest.NewRequest(http.MethodGet, "/", nil)
	r.AddCookie(cookies[0])
	return r
}

func httpStatus(err error) int {
	status, ok := err.(interface{ HTTPStatus() int })
	if !ok {
		return 0
	}
	return status.HTTPStatus()
}
