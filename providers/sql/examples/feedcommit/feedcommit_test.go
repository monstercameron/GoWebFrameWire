package feedcommit

import (
	"bytes"
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"html"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/monstercameron/GoWebFrameWerks/rpc"
	"github.com/monstercameron/GoWebFrameWire/identity"
	"github.com/monstercameron/GoWebFrameWire/providers/sql/internal/pgtest"
	"github.com/monstercameron/GoWebFrameWire/providers/sql/pgapproval"
	"github.com/monstercameron/GoWebFrameWire/providers/sql/pgevent"
	"github.com/monstercameron/GoWebFrameWire/providers/sql/pggrant"
	"github.com/monstercameron/GoWebFrameWire/providers/sql/pgjob"
	"github.com/monstercameron/GoWebFrameWire/providers/sql/pgreplay"
	"github.com/monstercameron/GoWebFrameWire/providers/sql/postgres"
)

func TestCommitAcrossTwoPools(t *testing.T) {
	if os.Getenv("WIRE_TEST_RESTORE") == "1" && os.Getenv("WIRE_POSTGRES_DSN") == "" {
		t.Fatal("restore drill requires WIRE_POSTGRES_DSN for a disposable cluster")
	}
	dsn := pgtest.DSN(t)
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()

	poolA := openPool(t, ctx, dsn)
	poolB := openPool(t, ctx, dsn)
	poolA.SetMaxOpenConns(4)
	poolB.SetMaxOpenConns(4)
	installFeedSchema(t, ctx, poolA)
	serviceA, err := New(poolA)
	if err != nil {
		t.Fatal(err)
	}
	serviceB, err := New(poolB)
	if err != nil {
		t.Fatal(err)
	}
	grants, err := pggrant.New(poolA)
	if err != nil {
		t.Fatal(err)
	}
	approvals, err := pgapproval.New(poolA)
	if err != nil {
		t.Fatal(err)
	}

	t.Run("restore", func(t *testing.T) {
		testRestore(t, ctx, dsn, serviceA)
	})

	t.Run("human review gates the exact write", func(t *testing.T) {
		principal, human, approval, post := preparePending(t, ctx, grants, approvals)
		csrf := newSessionCSRF(t)
		page := approvalPage(t, grants, approvals, principal, human, csrf)
		get := approvalPageRequest(t, http.MethodGet, approval.ID, "", csrf)
		getResult := httptest.NewRecorder()
		page.ServeHTTP(getResult, get)
		if getResult.Code != http.StatusOK {
			t.Fatalf("approval GET status = %d, want %d: %s", getResult.Code, http.StatusOK, getResult.Body.String())
		}
		wantTarget := "/feeds/" + post.FeedID
		wantBody := string(post.Body)
		pageHTML := getResult.Body.String()
		for _, want := range []string{html.EscapeString(wantTarget), html.EscapeString(wantBody)} {
			if !strings.Contains(pageHTML, want) {
				t.Fatalf("approval projection omitted escaped reviewed value %q", want)
			}
		}
		if strings.Contains(pageHTML, wantBody) && strings.Contains(wantBody, "<script>") {
			t.Fatal("approval projection rendered reviewed body as raw HTML")
		}
		digest := approvalFormValue(t, pageHTML, "digest")
		if strings.Contains(pageHTML, csrf.id) {
			t.Fatal("review exposed the session cookie")
		}
		if approvalFormValue(t, pageHTML, "csrf") != csrf.token {
			t.Fatal("approval page did not bind the form to the session CSRF token")
		}

		if _, err := serviceB.Resume(ctx, principal, approval.ID, approval.Key.OperationID, post); !errors.Is(err, pgapproval.ErrNotFound) {
			t.Fatalf("pending resume = %v, want missing", err)
		}
		if got := countApprovalState(t, ctx, poolA, approval.ID, "approved"); got != 0 {
			t.Fatalf("approved rows before confirmation = %d, want 0", got)
		}
		if got := countFor(t, ctx, poolA, approval.Key.OperationID); got != [3]int{} {
			t.Fatalf("business effects before confirmation = %v, want [0 0 0]", got)
		}
		tampered := approvalPageRequest(t, http.MethodPost, approval.ID,
			url.Values{"csrf": {csrf.token}, "digest": {strings.Repeat("0", len(digest))}, "decision": {"confirm"}}.Encode(), csrf)
		tamperedResult := httptest.NewRecorder()
		page.ServeHTTP(tamperedResult, tampered)
		if tamperedResult.Code != http.StatusConflict {
			t.Fatalf("tampered POST status = %d, want %d", tamperedResult.Code, http.StatusConflict)
		}
		if _, _, err := approvals.Pending(ctx, approval.ID); err != nil {
			t.Fatalf("tampered POST changed pending approval: %v", err)
		}
		if got := countApprovalState(t, ctx, poolA, approval.ID, "approved"); got != 0 {
			t.Fatalf("approved rows after tampered POST = %d, want 0", got)
		}
		if got := countFor(t, ctx, poolA, approval.Key.OperationID); got != [3]int{} {
			t.Fatalf("business effects after tampered POST = %v, want [0 0 0]", got)
		}

		confirm := approvalPageRequest(t, http.MethodPost, approval.ID,
			url.Values{"csrf": {csrf.token}, "digest": {digest}, "decision": {"confirm"}}.Encode(), csrf)
		confirmResult := httptest.NewRecorder()
		page.ServeHTTP(confirmResult, confirm)
		if confirmResult.Code != http.StatusOK || !strings.Contains(confirmResult.Body.String(), "Request approved.") {
			t.Fatalf("confirmation POST status = %d, want %d: %s", confirmResult.Code, http.StatusNoContent, confirmResult.Body.String())
		}
		if got := countApprovalState(t, ctx, poolA, approval.ID, "approved"); got != 1 {
			t.Fatalf("approved rows after confirmation = %d, want exactly 1", got)
		}
		if got := countFor(t, ctx, poolB, approval.Key.OperationID); got != [3]int{} {
			t.Fatalf("confirmation executed effects %v, want [0 0 0]", got)
		}
		changed := post
		changed.Body = []byte("changed")
		if _, err := serviceB.Resume(ctx, principal, approval.ID, approval.Key.OperationID, changed); !errors.Is(err, pgapproval.ErrNotFound) {
			t.Fatalf("altered post = %v, want missing", err)
		}
		if _, err := serviceB.Resume(ctx, principal, approval.ID, approval.Key.OperationID, post); err != nil {
			t.Fatalf("commit confirmed post through second pool: %v", err)
		}
		assertOnce(t, ctx, poolB, approval.Key.OperationID)
	})

	t.Run("revocation after confirmation prevents first commit", func(t *testing.T) {
		principal, approval, post := prepare(t, ctx, grants, approvals)
		if _, err := grants.Revoke(ctx, principal, principal.Revision); err != nil {
			t.Fatal(err)
		}
		if _, err := serviceB.Commit(ctx, principal, approval, post); !errors.Is(err, pggrant.ErrConflict) {
			t.Fatalf("commit after revocation = %v, want grant conflict", err)
		}
		if got := countFor(t, ctx, poolB, approval.Key.OperationID); got != [3]int{} {
			t.Fatalf("effects after revocation = %v, want [0 0 0]", got)
		}
	})

	t.Run("wrong target and reduced scopes cannot use approval", func(t *testing.T) {
		p, a, post := prepare(t, ctx, grants, approvals)
		changed := post
		changed.FeedID = "other"
		if _, err := serviceA.Commit(ctx, p, a, changed); err == nil {
			t.Fatal("changed feed was approved")
		}
		changed.FeedID = "other/tenant"
		if validID(changed.FeedID) {
			t.Fatal("ambiguous feed ID accepted")
		}
		limited := p
		limited.Scopes = nil
		if _, err := serviceA.Commit(ctx, limited, a, post); err == nil {
			t.Fatal("missing write scope accepted")
		}
		if _, err := serviceA.Commit(ctx, p, a, post); err != nil {
			t.Fatal(err)
		}
		if _, err := serviceB.Commit(ctx, limited, a, post); err == nil {
			t.Fatal("missing write scope accepted on replay")
		}
		assertOnce(t, ctx, poolA, a.Key.OperationID)
	})

	t.Run("rollback restores approval and leaves no partial state", func(t *testing.T) {
		principal, approval, post := prepare(t, ctx, grants, approvals)
		// Force a database error after the transaction has consumed the approval.
		if _, err := poolA.ExecContext(ctx, `CREATE FUNCTION fail_feed_post() RETURNS trigger LANGUAGE plpgsql AS $$
			BEGIN RAISE EXCEPTION 'requested rollback'; END $$`); err != nil {
			t.Fatal(err)
		}
		if _, err := poolA.ExecContext(ctx, `CREATE TRIGGER fail_feed_post BEFORE INSERT ON feed_posts
			FOR EACH ROW EXECUTE FUNCTION fail_feed_post()`); err != nil {
			t.Fatal(err)
		}
		if _, err := serviceA.Commit(ctx, principal, approval, post); err == nil {
			t.Fatal("commit with failing post trigger succeeded")
		}
		if _, err := poolA.ExecContext(ctx, `DROP TRIGGER fail_feed_post ON feed_posts`); err != nil {
			t.Fatal(err)
		}
		if _, err := poolA.ExecContext(ctx, `DROP FUNCTION fail_feed_post()`); err != nil {
			t.Fatal(err)
		}
		if got := countFor(t, ctx, poolA, approval.Key.OperationID); got != [3]int{} {
			t.Fatalf("post/event/job counts after rollback = %v, want [0 0 0]", got)
		}
		result, err := serviceB.Commit(ctx, principal, approval, post)
		if err != nil || result.Replayed {
			t.Fatalf("commit after rollback = (%+v, %v), want fresh success", result, err)
		}
		assertOnce(t, ctx, poolB, approval.Key.OperationID)
	})

	t.Run("concurrent resumes through independent pools", func(t *testing.T) {
		principal, approval, post := prepare(t, ctx, grants, approvals)
		start := make(chan struct{})
		results := make(chan commitResult, 2)
		var wg sync.WaitGroup
		for _, service := range []*Service{serviceA, serviceB} {
			wg.Add(1)
			go func(service *Service) {
				defer wg.Done()
				<-start
				result, err := service.Resume(ctx, principal, approval.ID, approval.Key.OperationID, post)
				results <- commitResult{result: result, err: err}
			}(service)
		}
		close(start)
		wg.Wait()
		close(results)
		fresh, replayed := 0, 0
		for result := range results {
			if result.err != nil {
				t.Fatalf("concurrent commit: %v", result.err)
			}
			if result.result.Replayed {
				replayed++
			} else {
				fresh++
			}
		}
		if fresh != 1 || replayed != 1 {
			t.Fatalf("concurrent outcomes = (%d fresh, %d replayed), want (1, 1)", fresh, replayed)
		}
		assertOnce(t, ctx, poolA, approval.Key.OperationID)
	})

	t.Run("lost acknowledgement returns safe public replay", func(t *testing.T) {
		principal, approval, post := prepare(t, ctx, grants, approvals)
		if _, err := serviceA.Commit(ctx, principal, approval, post); err != nil {
			t.Fatalf("first commit: %v", err)
		}
		got, err := serviceB.Resume(ctx, principal, approval.ID, approval.Key.OperationID, post)
		if err != nil || !got.Replayed || !bytes.Equal(got.PublicBytes, []byte(publicReceipt)) {
			t.Fatalf("retry after lost acknowledgement = (%+v, %v), want safe replay", got, err)
		}
		for _, private := range [][]byte{post.Body, []byte(approval.ID), []byte(principal.Tenant), []byte(principal.GrantID)} {
			if bytes.Contains(got.PublicBytes, private) {
				t.Fatalf("public replay exposed private bytes %q", private)
			}
		}
		assertOnce(t, ctx, poolB, approval.Key.OperationID)
		if _, err := grants.Revoke(ctx, principal, principal.Revision); err != nil {
			t.Fatalf("revoke grant: %v", err)
		}
		if _, err := serviceB.Resume(ctx, principal, approval.ID, approval.Key.OperationID, post); err == nil {
			t.Fatal("replayed result after grant revocation")
		}
		assertOnce(t, ctx, poolB, approval.Key.OperationID)
	})
}

type commitResult struct {
	result Result
	err    error
}

func openPool(t *testing.T, ctx context.Context, dsn string) *sql.DB {
	t.Helper()
	db, err := postgres.Open(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Errorf("close PostgreSQL pool: %v", err)
		}
	})
	return db
}

func prepare(t *testing.T, ctx context.Context, grants *pggrant.Store, approvals *pgapproval.Store) (identity.Principal, pgapproval.Approval, Post) {
	t.Helper()
	principal, human, approval, post := preparePending(t, ctx, grants, approvals)
	csrf := newSessionCSRF(t)
	page := approvalPage(t, grants, approvals, principal, human, csrf)
	get := approvalPageRequest(t, http.MethodGet, approval.ID, "", csrf)
	getResult := httptest.NewRecorder()
	page.ServeHTTP(getResult, get)
	if getResult.Code != http.StatusOK {
		t.Fatalf("approval GET status = %d, want %d: %s", getResult.Code, http.StatusOK, getResult.Body.String())
	}
	digest := approvalFormValue(t, getResult.Body.String(), "digest")
	confirm := approvalPageRequest(t, http.MethodPost, approval.ID,
		url.Values{"csrf": {csrf.token}, "digest": {digest}, "decision": {"confirm"}}.Encode(), csrf)
	confirmResult := httptest.NewRecorder()
	page.ServeHTTP(confirmResult, confirm)
	if confirmResult.Code != http.StatusOK || !strings.Contains(confirmResult.Body.String(), "Request approved.") {
		t.Fatalf("confirmation POST status = %d, want %d: %s", confirmResult.Code, http.StatusNoContent, confirmResult.Body.String())
	}
	return principal, approval, post
}

func preparePending(t *testing.T, ctx context.Context, grants *pggrant.Store, approvals *pgapproval.Store) (identity.Principal, identity.Principal, pgapproval.Approval, Post) {
	t.Helper()
	suffix := uniqueID(t)
	grant := pggrant.Grant{
		Tenant: "tenant-" + suffix, Subject: "subject-" + suffix, Issuer: "issuer",
		Audience: "feed", ClientID: "agent-" + suffix, GrantID: "grant-" + suffix,
		ExpiresAt: time.Now().Add(time.Hour),
	}
	revision, err := grants.Provision(ctx, grant, 0)
	if err != nil {
		t.Fatalf("provision grant: %v", err)
	}
	principal := identity.Principal{
		Tenant: grant.Tenant, Subject: grant.Subject, Issuer: grant.Issuer,
		Audience: grant.Audience, ClientID: grant.ClientID, GrantID: grant.GrantID,
		Revision: revision, Delegated: true, Scopes: []string{"feed:write"}, ExpiresAt: grant.ExpiresAt,
	}
	human := identity.Principal{
		Tenant: grant.Tenant, Subject: grant.Subject, Issuer: grant.Issuer,
		Audience: grant.Audience, ExpiresAt: time.Now().Add(time.Hour),
	}
	post := Post{FeedID: "feed-" + suffix, Body: []byte(`private post <script>alert("xss")</script> ` + suffix)}
	input, err := canonicalPost(post)
	if err != nil {
		t.Fatalf("encode approved post: %v", err)
	}
	key := rpc.ReplayKey{
		Application: applicationID, Tenant: principal.Tenant, Issuer: principal.Issuer,
		Subject: principal.Subject, Client: principal.ClientID, Delegation: delegation,
		Method: postMethod, OperationID: "post-" + suffix,
	}
	approval := pgapproval.Approval{
		ID: "approval-" + suffix, Key: key, GrantID: principal.GrantID,
		Revision: principal.Revision, Digest: rpc.ReplayDigest(input), ExpiresAt: time.Now().Add(10 * time.Minute),
	}
	if err := approvals.Prepare(ctx, approval, input); err != nil {
		t.Fatalf("prepare approval: %v", err)
	}
	return principal, human, approval, post
}

type sessionCSRF struct {
	id    string
	token string
}

func newSessionCSRF(t *testing.T) sessionCSRF {
	t.Helper()
	id := "session-" + uniqueID(t)
	return sessionCSRF{id: id, token: "csrf-" + uniqueID(t)}
}

func approvalPage(t *testing.T, grants *pggrant.Store, approvals *pgapproval.Store, agent, human identity.Principal, csrf sessionCSRF) http.Handler {
	t.Helper()
	handler, err := pgapproval.NewPage(pgapproval.PageConfig{
		Store: approvals, Origin: "https://feed.example", Application: applicationID, Audience: "feed",
		Authenticate: func(_ context.Context, r *http.Request) (identity.Principal, error) {
			if cookie, err := r.Cookie("session"); err != nil || cookie.Value != csrf.id {
				return identity.Principal{}, identity.Unauthenticated().Err()
			}
			return human, nil
		},
		CheckGrant: func(ctx context.Context, p identity.Principal, approval pgapproval.Approval) error {
			if p.Delegated || p.Subject != human.Subject || p.Tenant != human.Tenant || p.Issuer != human.Issuer ||
				approval.Key.Subject != human.Subject || approval.Key.Tenant != human.Tenant || approval.Key.Issuer != human.Issuer ||
				approval.Key.Method != postMethod || approval.Key.Delegation != delegation || approval.Key.Client != agent.ClientID || approval.GrantID != agent.GrantID || approval.Revision != agent.Revision {
				return identity.Deny("").Err()
			}
			current, err := grants.Revision(ctx, agent)
			if err != nil {
				return err
			}
			if current != approval.Revision {
				return identity.Deny("").Err()
			}
			return nil
		},
		IssueCSRF: func(_ context.Context, r *http.Request) (string, error) {
			cookie, err := r.Cookie("session")
			if err != nil || cookie.Value != csrf.id {
				return "", identity.Unauthenticated().Err()
			}
			return csrf.token, nil
		},
		ValidateCSRF: func(_ context.Context, r *http.Request, token string) error {
			cookie, err := r.Cookie("session")
			if err != nil || cookie.Value != csrf.id || token != csrf.token {
				return identity.Deny("").Err()
			}
			return nil
		},
		ProjectReview: func(_ context.Context, a pgapproval.Approval, input []byte) (pgapproval.Review, error) {
			var reviewed struct {
				FeedID string `json:"feed_id"`
				Body   []byte `json:"body"`
			}
			if err := json.Unmarshal(input, &reviewed); err != nil || reviewed.FeedID == "" || len(reviewed.Body) == 0 {
				return pgapproval.Review{}, errors.New("invalid canonical feed post")
			}
			if a.Key.Method != postMethod || !strings.HasPrefix(a.Key.OperationID, "post-") {
				return pgapproval.Review{}, errors.New("unexpected approval operation")
			}
			return pgapproval.Review{Title: "Review feed post", Target: "/feeds/" + reviewed.FeedID, Summary: string(reviewed.Body)}, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	mux.Handle("GET /approve/{id}", handler)
	mux.Handle("POST /approve/{id}", handler)
	return mux
}

var approvalInputPattern = regexp.MustCompile(`<input type="hidden" name="([a-z]+)" value="([^"]*)">`)

func approvalFormValue(t *testing.T, page, name string) string {
	t.Helper()
	for _, match := range approvalInputPattern.FindAllStringSubmatch(page, -1) {
		if match[1] == name {
			return html.UnescapeString(match[2])
		}
	}
	t.Fatalf("approval page has no hidden %q field", name)
	return ""
}

func approvalPageRequest(t *testing.T, method, id, form string, csrf sessionCSRF) *http.Request {
	t.Helper()
	body := strings.NewReader(form)
	req := httptest.NewRequest(method, "https://feed.example/approve/"+url.PathEscape(id), body)
	req.Host = "feed.example"
	req.AddCookie(&http.Cookie{Name: "session", Value: csrf.id})
	if method == http.MethodPost {
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		req.Header.Set("Origin", "https://feed.example")
	}
	return req
}

func countApprovalState(t *testing.T, ctx context.Context, pool *sql.DB, approvalID, state string) int {
	t.Helper()
	var count int
	if err := pool.QueryRowContext(ctx, `SELECT count(*) FROM wire_approvals WHERE id = $1 AND state = $2`, approvalID, state).Scan(&count); err != nil {
		t.Fatalf("count approval state: %v", err)
	}
	return count
}

func assertOnce(t *testing.T, ctx context.Context, pool *sql.DB, postID string) {
	t.Helper()
	got := countFor(t, ctx, pool, postID)
	want := [3]int{1, 1, 1}
	if got != want {
		t.Fatalf("post/event/job counts = %v, want %v", got, want)
	}
}

func countFor(t *testing.T, ctx context.Context, pool *sql.DB, postID string) [3]int {
	t.Helper()
	var got [3]int
	queries := [...]string{
		`SELECT count(*) FROM feed_posts WHERE post_id = $1`,
		`SELECT count(*) FROM wire_events WHERE payload->>'post_id' = $1`,
		`SELECT count(*) FROM wire_jobs WHERE convert_from(payload, 'UTF8')::jsonb->>'post_id' = $1`,
	}
	for i, query := range queries {
		if err := pool.QueryRowContext(ctx, query, postID).Scan(&got[i]); err != nil {
			t.Fatalf("count committed feed effect: %v", err)
		}
	}
	return got
}

func uniqueID(t *testing.T) string {
	t.Helper()
	var value [16]byte
	if _, err := rand.Read(value[:]); err != nil {
		t.Fatal(err)
	}
	return hex.EncodeToString(value[:])
}

func installFeedSchema(t *testing.T, ctx context.Context, poolA *sql.DB) {
	t.Helper()
	for _, statement := range []string{
		pggrant.Schema, pgapproval.Schema, pgreplay.Schema,
		pgevent.HeadSchema, pgevent.EventSchema, pgjob.Schema, pgjob.DueIndex,
		`CREATE TABLE feed_posts (
			tenant text NOT NULL, feed_id text NOT NULL, post_id text NOT NULL, body bytea NOT NULL, PRIMARY KEY (tenant, post_id)
		)`,
	} {
		if _, err := poolA.ExecContext(ctx, statement); err != nil {
			t.Fatalf("apply example schema: %v", err)
		}
	}
}
