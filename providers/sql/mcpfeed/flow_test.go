package mcpfeed_test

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
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/monstercameron/GoWebFrameWerks/rpc"
	"github.com/monstercameron/GoWebFrameWire/identity"
	"github.com/monstercameron/GoWebFrameWire/mcp"
	"github.com/monstercameron/GoWebFrameWire/providers/sql/examples/feedcommit"
	"github.com/monstercameron/GoWebFrameWire/providers/sql/internal/pgtest"
	"github.com/monstercameron/GoWebFrameWire/providers/sql/pgapproval"
	"github.com/monstercameron/GoWebFrameWire/providers/sql/pgevent"
	"github.com/monstercameron/GoWebFrameWire/providers/sql/pggrant"
	"github.com/monstercameron/GoWebFrameWire/providers/sql/pgjob"
	"github.com/monstercameron/GoWebFrameWire/providers/sql/pgreplay"
	"github.com/monstercameron/GoWebFrameWire/providers/sql/postgres"
	wire "github.com/monstercameron/GoWebFrameWire/wire"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"
)

const (
	resourceURL = "https://tools.example.test/mcp"
	pageOrigin  = "https://feed.example.test"
	appAudience = "https://feed.example.test/session"
	toolName    = "feed_post"
	postScope   = "feed:write"
	readScope   = "feed:read"
	readTool    = "feed_read"
)

type postArgs struct {
	FeedID string `json:"feed_id"`
	Body   string `json:"body"`
}

type feedReadArgs struct {
	FeedID string `json:"feed_id"`
}

type feedReadResult struct {
	Body string `json:"body"`
}

type testAuthenticator struct{ principal identity.Principal }

func (a testAuthenticator) Authenticate(_ context.Context, credential identity.Credential, audience string) (identity.Principal, identity.Outcome) {
	if audience != resourceURL || credential.Header().Get("Authorization") != "Bearer scoped-test-token" {
		return identity.Principal{}, identity.Unauthenticated()
	}
	return a.principal, identity.Allow()
}

func TestApprovedMCPFeedPostAcrossInstances(t *testing.T) {
	dsn := pgtest.DSN(t)
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	poolA, poolB := openPool(t, ctx, dsn), openPool(t, ctx, dsn)
	poolA.SetMaxOpenConns(4)
	poolB.SetMaxOpenConns(4)
	for _, statement := range []string{
		pggrant.Schema, pgapproval.Schema, pgreplay.Schema,
		pgevent.HeadSchema, pgevent.EventSchema, pgjob.Schema, pgjob.DueIndex,
		`CREATE TABLE feed_posts (tenant text NOT NULL, feed_id text NOT NULL, post_id text NOT NULL, body bytea NOT NULL, PRIMARY KEY (tenant, post_id))`,
	} {
		if _, err := poolA.ExecContext(ctx, statement); err != nil {
			t.Fatalf("apply integration schema: %v", err)
		}
	}
	serviceA, err := feedcommit.NewForAudience(poolA, resourceURL)
	if err != nil {
		t.Fatal(err)
	}
	serviceB, err := feedcommit.NewForAudience(poolB, resourceURL)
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

	suffix := uniqueID(t)
	grant := pggrant.Grant{
		Tenant: "tenant-" + suffix, Subject: "subject-" + suffix, Issuer: "https://issuer.example.test",
		Audience: resourceURL, ClientID: "agent-" + suffix, GrantID: "grant-" + suffix, ExpiresAt: time.Now().Add(time.Hour),
	}
	revision, err := grants.Provision(ctx, grant, 0)
	if err != nil {
		t.Fatalf("provision scoped MCP grant: %v", err)
	}
	principal := identity.Principal{
		Tenant: grant.Tenant, Subject: grant.Subject, Issuer: grant.Issuer, Audience: resourceURL,
		ClientID: grant.ClientID, GrantID: grant.GrantID, Revision: revision,
		Delegated: true, Scopes: []string{postScope}, ExpiresAt: grant.ExpiresAt,
	}
	// The page session and delegated grant refer to the same human subject, while
	// remaining independent credentials with separate audiences and CSRF state.
	human := identity.Principal{Tenant: grant.Tenant, Subject: grant.Subject, Issuer: grant.Issuer, Audience: appAudience, ExpiresAt: time.Now().Add(time.Hour)}
	post := feedcommit.Post{FeedID: "feed-" + suffix, Body: []byte("reviewed post " + suffix)}
	operationID := "post-" + suffix

	registry := rpc.NewRegistry()
	action := rpc.Action[feedcommit.Post, feedcommit.Result](registry, "feed.Post")
	newWire := func(service *feedcommit.Service) *wire.Server {
		t.Helper()
		s, err := wire.New(
			wire.WithAuthenticator(resourceURL, testAuthenticator{principal: principal}), wire.WithRegistry(registry),
			wire.WithProcedure(action, func(ctx context.Context, in feedcommit.Post) (feedcommit.Result, error) {
				reference, ok := mcp.ApprovalReference(ctx)
				if !ok {
					return feedcommit.Result{}, errors.New("missing MCP approval reference")
				}
				caller, ok := identity.From(ctx)
				if !ok {
					return feedcommit.Result{}, identity.Unauthenticated().Err()
				}
				return service.Resume(ctx, caller, reference, operationID, in)
			}, func(_ context.Context, p identity.Principal) identity.Outcome {
				if p.Audience != resourceURL || p.GrantID != principal.GrantID || !p.Delegated || !hasScope(p.Scopes, postScope) {
					return identity.Deny("")
				}
				return identity.Allow()
			}),
		)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := s.Shutdown(context.Background()); err != nil {
				t.Errorf("shut down Wire server: %v", err)
			}
		})
		return s
	}
	newAdapter := func(service *feedcommit.Service) *mcp.Server {
		t.Helper()
		s, err := mcp.New(newWire(service), mcp.ResourceConfig{
			URL: mustURL(t, resourceURL), ApplicationAudience: appAudience, Issuers: []string{principal.Issuer}, AllowMissingOrigin: true,
		}, mcp.WithActionTool(action, toolName, postScope, pageOrigin+"/approve", mcp.ActionBinding[feedcommit.Post]{
			Prepare: func(ctx context.Context, in feedcommit.Post) (string, error) {
				if in.FeedID != post.FeedID || !bytes.Equal(in.Body, post.Body) {
					return "", errors.New("MCP projection changed the post")
				}
				caller, ok := identity.From(ctx)
				if !ok {
					return "", identity.Unauthenticated().Err()
				}
				return service.Prepare(ctx, caller, operationID, in)
			},
			Resume: func(ctx context.Context, in feedcommit.Post, reference string) error {
				caller, ok := identity.From(ctx)
				if !ok {
					return identity.Unauthenticated().Err()
				}
				_, err := service.CheckApproval(ctx, caller, reference, operationID, in)
				return err
			},
		}, func(_ context.Context, in postArgs) (feedcommit.Post, error) {
			return feedcommit.Post{FeedID: in.FeedID, Body: []byte(in.Body)}, nil
		}, func(_ context.Context, out feedcommit.Result) (string, error) { return string(out.PublicBytes), nil }))
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	adapterA, adapterB := newAdapter(serviceA), newAdapter(serviceB)
	csrf := sessionCSRF{id: "session-" + suffix, token: "csrf-" + suffix}
	page := approvalPage(t, grants, approvals, principal, human, csrf)
	args := postArgs{FeedID: post.FeedID, Body: string(post.Body)}

	initial, err := callTool(adapterA.Handler(), 1, args, "", false)
	if err != nil {
		t.Fatal(err)
	}
	if initial.Code != http.StatusOK || !strings.Contains(initial.Body.String(), `"resultType":"input_required"`) {
		t.Fatalf("initial MCP tool call = (%d, %s), want URL approval request", initial.Code, initial.Body)
	}
	var prepared struct {
		Result struct {
			RequestState  string `json:"requestState"`
			InputRequests map[string]struct {
				Params struct {
					URL string `json:"url"`
				} `json:"params"`
			} `json:"inputRequests"`
		} `json:"result"`
	}
	if err := json.Unmarshal(initial.Body.Bytes(), &prepared); err != nil {
		t.Fatalf("decode MCP preparation response: %v", err)
	}
	reference := prepared.Result.RequestState
	request, ok := prepared.Result.InputRequests["approval"]
	if !ok || reference == "" || request.Params.URL != pageOrigin+"/approve/"+reference {
		t.Fatalf("MCP approval response has mismatched URL and state: %+v", prepared)
	}

	// An MCP client acceptance echo cannot substitute for the user's page POST.
	clientEcho, err := callTool(adapterA.Handler(), 2, args, reference, true)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(clientEcho.Body.String(), `"isError":true`) {
		t.Fatalf("client echo alone = %s, want denied pending approval", clientEcho.Body)
	}
	assertCounts(t, ctx, poolA, operationID, [3]int{})

	get := approvalPageRequest(http.MethodGet, reference, "", csrf)
	getResult := httptest.NewRecorder()
	page.ServeHTTP(getResult, get)
	if getResult.Code != http.StatusOK || !strings.Contains(html.UnescapeString(getResult.Body.String()), string(post.Body)) {
		t.Fatalf("human review GET = (%d, %s), want exact post projection", getResult.Code, getResult.Body)
	}
	digest := approvalFormValue(t, getResult.Body.String(), "digest")
	invalid := approvalPageRequest(http.MethodPost, reference, url.Values{"csrf": {"wrong"}, "digest": {digest}, "decision": {"confirm"}}.Encode(), csrf)
	bad := httptest.NewRecorder()
	page.ServeHTTP(bad, invalid)
	if bad.Code != http.StatusForbidden {
		t.Fatalf("invalid CSRF got %d, want 403", bad.Code)
	}
	confirm := approvalPageRequest(http.MethodPost, reference, url.Values{"csrf": {csrf.token}, "digest": {digest}, "decision": {"confirm"}}.Encode(), csrf)
	confirmResult := httptest.NewRecorder()
	page.ServeHTTP(confirmResult, confirm)
	if confirmResult.Code != http.StatusOK || !strings.Contains(confirmResult.Body.String(), "Request approved.") {
		t.Fatalf("human confirmation POST = (%d, %s), want approved", confirmResult.Code, confirmResult.Body)
	}

	changed := postArgs{FeedID: post.FeedID, Body: "modified after review"}
	denied, err := callTool(adapterB.Handler(), 3, changed, reference, true)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(denied.Body.String(), `"isError":true`) {
		t.Fatalf("modified post continuation = %s, want denied", denied.Body)
	}
	assertCounts(t, ctx, poolA, operationID, [3]int{})

	start := make(chan struct{})
	results := make(chan struct {
		response *httptest.ResponseRecorder
		err      error
	}, 2)
	var wg sync.WaitGroup
	for i, handler := range []http.Handler{adapterA.Handler(), adapterB.Handler()} {
		wg.Add(1)
		go func(id int, handler http.Handler) {
			defer wg.Done()
			<-start
			response, err := callTool(handler, 10+id, args, reference, true)
			results <- struct {
				response *httptest.ResponseRecorder
				err      error
			}{response, err}
		}(i, handler)
	}
	close(start)
	wg.Wait()
	close(results)
	for result := range results {
		if result.err != nil {
			t.Errorf("encode concurrent MCP request: %v", result.err)
			continue
		}
		if !completed(result.response) {
			t.Errorf("concurrent approved MCP resume = (%d, %s), want success/replay", result.response.Code, result.response.Body)
		}
	}
	// A caller that lost the acknowledgement retries on a different replica.
	retry, err := callTool(adapterB.Handler(), 12, args, reference, true)
	if err != nil || !completed(retry) {
		t.Fatalf("retry failed: %v, response %v", err, retry)
	}
	if _, err := grants.Revoke(ctx, principal, revision); err != nil {
		t.Fatal(err)
	}
	revoked, err := callTool(adapterA.Handler(), 13, args, reference, true)
	if err != nil || !strings.Contains(revoked.Body.String(), `"isError":true`) || strings.Contains(revoked.Body.String(), "created") {
		t.Fatalf("revoked replay: %v, response %v", err, revoked)
	}
	assertCounts(t, ctx, poolA, operationID, [3]int{1, 1, 1})
}

func TestDelegatedMCPFeedReadAcrossInstances(t *testing.T) {
	dsn := pgtest.DSN(t)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	poolA, poolB := openPool(t, ctx, dsn), openPool(t, ctx, dsn)
	for _, statement := range []string{
		`CREATE TABLE feed_posts (tenant text NOT NULL, feed_id text NOT NULL, post_id text NOT NULL, body bytea NOT NULL, PRIMARY KEY (tenant, post_id))`,
		`INSERT INTO feed_posts (tenant, feed_id, post_id, body) VALUES ('tenant-a', 'feed-a', 'post-a', 'visible to tenant-a'), ('tenant-b', 'feed-b', 'post-b', 'private to tenant-b')`,
	} {
		if _, err := poolA.ExecContext(ctx, statement); err != nil {
			t.Fatalf("prepare feed data: %v", err)
		}
	}

	registry := rpc.NewRegistry()
	query := rpc.Query[feedReadArgs, feedReadResult](registry, "feed.Read")
	principal := identity.Principal{
		Tenant: "tenant-a", Subject: "subject-a", Issuer: "https://issuer.example.test", Audience: resourceURL,
		ClientID: "agent-a", GrantID: "grant-a", Revision: 1, Delegated: true,
		Scopes: []string{readScope}, ExpiresAt: time.Now().Add(time.Hour),
	}
	newAdapter := func(pool *sql.DB) *mcp.Server {
		t.Helper()
		s, err := wire.New(
			wire.WithAuthenticator(resourceURL, testAuthenticator{principal: principal}),
			wire.WithRegistry(registry),
			wire.WithProcedure(query, func(ctx context.Context, in feedReadArgs) (feedReadResult, error) {
				caller, ok := identity.From(ctx)
				if !ok || caller.Subject != principal.Subject || caller.ClientID != principal.ClientID || !caller.Delegated {
					return feedReadResult{}, identity.Unauthenticated().Err()
				}
				var body []byte
				err := pool.QueryRowContext(ctx,
					`SELECT body FROM feed_posts WHERE tenant = $1 AND feed_id = $2 ORDER BY post_id LIMIT 1`,
					caller.Tenant, in.FeedID).Scan(&body)
				if err != nil {
					return feedReadResult{}, err
				}
				return feedReadResult{Body: string(body)}, nil
			}, func(_ context.Context, p identity.Principal) identity.Outcome {
				if p.Tenant != principal.Tenant || p.ClientID != principal.ClientID || !hasScope(p.Scopes, readScope) {
					return identity.Deny("")
				}
				return identity.Allow()
			}),
		)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := s.Shutdown(context.Background()); err != nil {
				t.Errorf("shut down Wire server: %v", err)
			}
		})
		adapter, err := mcp.New(s, mcp.ResourceConfig{
			URL: mustURL(t, resourceURL), ApplicationAudience: appAudience,
			Issuers: []string{principal.Issuer}, AllowMissingOrigin: true,
		}, mcp.WithQueryTool(query, readTool, readScope,
			func(_ context.Context, in feedReadArgs) (feedReadArgs, error) { return in, nil },
			func(_ context.Context, out feedReadResult) (feedReadResult, error) { return out, nil },
		))
		if err != nil {
			t.Fatal(err)
		}
		return adapter
	}

	adapters := []*mcp.Server{newAdapter(poolA), newAdapter(poolB)}
	for i, adapter := range adapters {
		listed, err := callFeedRead(adapter.Handler(), 1, "", "")
		if err != nil || !strings.Contains(listed.Body.String(), `"name":"feed_read"`) ||
			!strings.Contains(listed.Body.String(), `"feed_id"`) || !strings.Contains(listed.Body.String(), `"body"`) ||
			strings.Contains(listed.Body.String(), "private") {
			t.Fatalf("replica %c discovery = (%v, %s), want feed_read", 'A'+i, err, listed.Body)
		}
		read, err := callFeedRead(adapter.Handler(), 2, "feed-a", readTool)
		if err != nil || read.Code != http.StatusOK || !strings.Contains(read.Body.String(), "visible to tenant-a") || strings.Contains(read.Body.String(), "private to tenant-b") {
			t.Fatalf("replica %c scoped feed read = (%v, %d, %s)", 'A'+i, err, read.Code, read.Body)
		}
		crossTenant, err := callFeedRead(adapter.Handler(), 3, "feed-b", readTool)
		if err != nil || strings.Contains(crossTenant.Body.String(), "private to tenant-b") {
			t.Fatalf("replica %c disclosed a cross-tenant feed: (%v, %s)", 'A'+i, err, crossTenant.Body)
		}
	}
}

func callFeedRead(handler http.Handler, id int, feedID, tool string) (*httptest.ResponseRecorder, error) {
	params := map[string]any{"_meta": map[string]any{
		sdk.MetaKeyProtocolVersion:    "2026-07-28",
		sdk.MetaKeyClientInfo:         map[string]string{"name": "mcpfeed-test", "version": "1"},
		sdk.MetaKeyClientCapabilities: map[string]any{},
	}}
	method := "tools/list"
	if tool != "" {
		method = "tools/call"
		params["name"] = tool
		params["arguments"] = feedReadArgs{FeedID: feedID}
	}
	body, err := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": id, "method": method, "params": params})
	if err != nil {
		return nil, err
	}
	req := httptest.NewRequest(http.MethodPost, resourceURL, bytes.NewReader(body))
	req.Host = "tools.example.test"
	req.Header.Set("Authorization", "Bearer scoped-test-token")
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	req.Header.Set("MCP-Protocol-Version", "2026-07-28")
	req.Header.Set("Mcp-Method", method)
	if tool != "" {
		req.Header.Set("Mcp-Name", tool)
	}
	result := httptest.NewRecorder()
	handler.ServeHTTP(result, req)
	return result, nil
}

func completed(response *httptest.ResponseRecorder) bool {
	body := response.Body.String()
	return response.Code == http.StatusOK && strings.Contains(body, `"resultType":"complete"`) && strings.Contains(body, "created") && !strings.Contains(body, `"isError":true`)
}

func callTool(handler http.Handler, id int, args postArgs, state string, accept bool) (*httptest.ResponseRecorder, error) {
	params := map[string]any{"_meta": map[string]any{
		sdk.MetaKeyProtocolVersion: "2026-07-28", sdk.MetaKeyClientInfo: map[string]string{"name": "mcpfeed-test", "version": "1"},
		sdk.MetaKeyClientCapabilities: map[string]any{"elicitation": map[string]any{"url": map[string]any{}}},
	}, "name": toolName, "arguments": args}
	if state != "" {
		params["requestState"] = state
	}
	if accept {
		params["inputResponses"] = map[string]any{"approval": map[string]any{"action": "accept"}}
	}
	body, err := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": id, "method": "tools/call", "params": params})
	if err != nil {
		return nil, err
	}
	req := httptest.NewRequest(http.MethodPost, resourceURL, bytes.NewReader(body))
	req.Host = "tools.example.test"
	req.Header.Set("Authorization", "Bearer scoped-test-token")
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	req.Header.Set("MCP-Protocol-Version", "2026-07-28")
	req.Header.Set("Mcp-Method", "tools/call")
	req.Header.Set("Mcp-Name", toolName)
	result := httptest.NewRecorder()
	handler.ServeHTTP(result, req)
	return result, nil
}

type sessionCSRF struct{ id, token string }

func approvalPage(t *testing.T, grants *pggrant.Store, approvals *pgapproval.Store, agent, human identity.Principal, csrf sessionCSRF) http.Handler {
	t.Helper()
	handler, err := pgapproval.NewPage(pgapproval.PageConfig{
		Store: approvals, Origin: pageOrigin, Application: "feed-app:" + resourceURL, Audience: appAudience,
		Authenticate: func(_ context.Context, r *http.Request) (identity.Principal, error) {
			cookie, err := r.Cookie("session")
			if err != nil || cookie.Value != csrf.id {
				return identity.Principal{}, identity.Unauthenticated().Err()
			}
			return human, nil
		},
		CheckGrant: func(ctx context.Context, p identity.Principal, approval pgapproval.Approval) error {
			if p.Delegated || p.Subject != human.Subject || p.Tenant != human.Tenant || p.Issuer != human.Issuer ||
				approval.Key.Application != "feed-app:"+resourceURL || approval.Key.Subject != human.Subject || approval.Key.Tenant != human.Tenant ||
				approval.Key.Client != agent.ClientID || approval.Key.Method != "feed.Post" || approval.GrantID != agent.GrantID || approval.Revision != agent.Revision {
				return identity.Deny("").Err()
			}
			revision, err := grants.Revision(ctx, agent)
			if err != nil {
				return err
			}
			if revision != approval.Revision {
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
		ProjectReview: func(_ context.Context, _ pgapproval.Approval, input []byte) (pgapproval.Review, error) {
			var reviewed struct {
				FeedID  string `json:"feed_id"`
				Body    []byte `json:"body"`
				Version uint8  `json:"version"`
			}
			if err := json.Unmarshal(input, &reviewed); err != nil || reviewed.FeedID == "" || len(reviewed.Body) == 0 || reviewed.Version != 1 {
				return pgapproval.Review{}, errors.New("invalid canonical feed post")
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

var hiddenInput = regexp.MustCompile(`<input type="hidden" name="([a-z]+)" value="([^"]*)">`)

func approvalFormValue(t *testing.T, page, name string) string {
	t.Helper()
	for _, match := range hiddenInput.FindAllStringSubmatch(page, -1) {
		if match[1] == name {
			return html.UnescapeString(match[2])
		}
	}
	t.Fatalf("approval page is missing %q", name)
	return ""
}

func approvalPageRequest(method, id, form string, csrf sessionCSRF) *http.Request {
	req := httptest.NewRequest(method, pageOrigin+"/approve/"+url.PathEscape(id), strings.NewReader(form))
	req.Host = "feed.example.test"
	req.AddCookie(&http.Cookie{Name: "session", Value: csrf.id})
	if method == http.MethodPost {
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		req.Header.Set("Origin", pageOrigin)
	}
	return req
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

func assertCounts(t *testing.T, ctx context.Context, pool *sql.DB, operationID string, want [3]int) {
	t.Helper()
	queries := [...]string{
		`SELECT count(*) FROM feed_posts WHERE post_id = $1`,
		`SELECT count(*) FROM wire_events WHERE payload->>'post_id' = $1`,
		// The pinned provider stores the post ID directly. The ordered
		// worker uses the same ID in a versioned summary envelope.
		`SELECT count(*) FROM wire_jobs WHERE CASE
			WHEN job_key LIKE 'v1/%' THEN convert_from(payload,'UTF8')::jsonb->>'post_id' = $1
			ELSE job_key = 'summary/' || $1 AND convert_from(payload,'UTF8') = $1 END`,
	}
	var got [3]int
	for i, query := range queries {
		if err := pool.QueryRowContext(ctx, query, operationID).Scan(&got[i]); err != nil {
			t.Fatalf("count durable feed effect: %v", err)
		}
	}
	if got != want {
		t.Fatalf("post/event/job counts = %v, want %v", got, want)
	}
}

func uniqueID(t *testing.T) string {
	t.Helper()
	var value [16]byte
	if _, err := rand.Read(value[:]); err != nil {
		t.Fatal(err)
	}
	return hex.EncodeToString(value[:])
}

func mustURL(t *testing.T, raw string) *url.URL {
	t.Helper()
	u, err := url.Parse(raw)
	if err != nil {
		t.Fatal(err)
	}
	return u
}

func hasScope(scopes []string, want string) bool {
	for _, scope := range scopes {
		if scope == want {
			return true
		}
	}
	return false
}
