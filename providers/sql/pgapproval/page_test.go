package pgapproval

import (
	"context"
	"crypto/sha256"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/monstercameron/GoWebFrameWerks/rpc"
	"github.com/monstercameron/GoWebFrameWire/identity"
)

const testOrigin = "https://app.example"

var digestField = regexp.MustCompile(`name="digest" value="([0-9a-f]{64})"`)

func TestPageReviewThenDecide(t *testing.T) {
	for _, choice := range []string{"confirm", "cancel"} {
		t.Run(choice, func(t *testing.T) {
			f := newPageFixture()
			mux := f.mux(t)

			page := serve(mux, getRequest())
			if page.Code != http.StatusOK {
				t.Fatalf("GET status = %d, want 200", page.Code)
			}
			body := page.Body.String()
			for _, want := range []string{"&lt;client&gt;", "/feed.Post", "https://target.example/feeds/7",
				"&lt;Post&gt;", "&lt;script&gt;safe&lt;/script&gt;"} {
				if !strings.Contains(body, want) {
					t.Errorf("page is missing %q", want)
				}
			}
			for _, secret := range []string{"<client>", "<script>", "private-secret-marker", "grant-1", "operation-1"} {
				if strings.Contains(body, secret) {
					t.Errorf("page exposes %q", secret)
				}
			}
			for name, want := range map[string]string{
				"Cache-Control": "private, no-store", "Referrer-Policy": "strict-origin",
			} {
				if got := page.Header().Get(name); got != want {
					t.Errorf("%s = %q, want %q", name, got, want)
				}
			}

			got := serve(mux, postRequest(formBody(choice, shownDigest(t, body))))
			want := "Request approved."
			if choice == "cancel" {
				want = "Request cancelled."
			}
			if !strings.Contains(got.Body.String(), want) || strings.Contains(got.Body.String(), "<form") {
				t.Errorf("decision result did not replace the form with %q", want)
			}
			if got.Code != http.StatusOK || f.confirmed != (choice == "confirm") || f.cancelled != (choice == "cancel") {
				t.Fatalf("POST status=%d confirmed=%v cancelled=%v", got.Code, f.confirmed, f.cancelled)
			}
			// CheckGrant sees the exact agent binding, although the user's own
			// identity carries no client, grant or revision.
			if len(f.checked) != 2 || f.checked[0] != f.approval || f.checked[1] != f.approval {
				t.Fatalf("CheckGrant approvals = %v, want the pending approval twice", f.checked)
			}
		})
	}
}

func TestPageRejectsSubstitutedReview(t *testing.T) {
	cases := map[string]func(*pageFixture){
		"client":     func(f *pageFixture) { f.approval.Key.Client = "client-2" },
		"delegation": func(f *pageFixture) { f.approval.Key.Delegation = "delegation-2" },
		"method":     func(f *pageFixture) { f.approval.Key.Method = "/feed.Delete" },
		"operation":  func(f *pageFixture) { f.approval.Key.OperationID = "operation-2" },
		"grant":      func(f *pageFixture) { f.approval.GrantID = "grant-2" },
		"revision":   func(f *pageFixture) { f.approval.Revision++ },
		"expiry":     func(f *pageFixture) { f.approval.ExpiresAt = f.approval.ExpiresAt.Add(time.Second) },
		"input": func(f *pageFixture) {
			f.input = []byte(`{"body":"other"}`)
			f.approval.Digest = sha256.Sum256(f.input)
		},
	}
	for name, substitute := range cases {
		t.Run(name, func(t *testing.T) {
			f := newPageFixture()
			mux := f.mux(t)
			shown := shownDigest(t, serve(mux, getRequest()).Body.String())
			substitute(f)
			got := serve(mux, postRequest(formBody("confirm", shown)))
			if got.Code != http.StatusConflict || f.confirmed {
				t.Fatalf("status=%d confirmed=%v, want 409 and unconfirmed", got.Code, f.confirmed)
			}
		})
	}
}

func TestPageIdentity(t *testing.T) {
	cases := []struct {
		name   string
		change func(*pageFixture, *http.Request)
		status int
	}{
		{"delegated", func(f *pageFixture, _ *http.Request) { f.principal.Delegated = true }, 403},
		{"authorization header", func(_ *pageFixture, r *http.Request) { r.Header.Set("Authorization", "Bearer x") }, 401},
		{"empty authorization header", func(_ *pageFixture, r *http.Request) { r.Header.Set("Authorization", "") }, 401},
		{"other audience", func(f *pageFixture, _ *http.Request) { f.principal.Audience = "https://app.example/mcp" }, 401},
		{"expired session", func(f *pageFixture, _ *http.Request) { f.principal.ExpiresAt = time.Now() }, 401},
		{"no subject", func(f *pageFixture, _ *http.Request) { f.principal.Subject = "" }, 401},
		{"other subject", func(f *pageFixture, _ *http.Request) { f.principal.Subject = "user-2" }, 404},
		{"other tenant", func(f *pageFixture, _ *http.Request) { f.principal.Tenant = "tenant-2" }, 404},
		{"other issuer", func(f *pageFixture, _ *http.Request) { f.principal.Issuer = "issuer-2" }, 404},
		{"other application", func(f *pageFixture, _ *http.Request) { f.approval.Key.Application = "other-app" }, 404},
		{"expired approval", func(f *pageFixture, _ *http.Request) { f.approval.ExpiresAt = time.Now() }, 404},
		{"tampered input", func(f *pageFixture, _ *http.Request) { f.input = []byte("changed") }, 503},
		{"invalid binding", func(f *pageFixture, _ *http.Request) { f.approval.Key.Client = "" }, 503},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newPageFixture()
			r := getRequest()
			tc.change(f, r)
			got := serve(f.mux(t), r)
			if got.Code != tc.status || f.projected || len(f.checked) != 0 {
				t.Fatalf("status=%d projected=%v grant checks=%d, want %d and no disclosure",
					got.Code, f.projected, len(f.checked), tc.status)
			}
		})
	}
}

func TestPageRequestValidation(t *testing.T) {
	digest := strings.Repeat("0", 64)
	valid := formBody("confirm", digest)
	cases := []struct {
		name   string
		change func(*http.Request)
		body   string
		status int
	}{
		{"other host", func(r *http.Request) { r.Host = "evil.example" }, valid, 421},
		{"other origin", func(r *http.Request) { r.Header.Set("Origin", "https://evil.example") }, valid, 403},
		{"null origin", func(r *http.Request) { r.Header.Set("Origin", "null") }, valid, 403},
		{"missing origin", func(r *http.Request) { r.Header.Del("Origin") }, valid, 403},
		{"two origins", func(r *http.Request) { r.Header.Add("Origin", testOrigin) }, valid, 403},
		{"query", func(r *http.Request) { r.URL.RawQuery = "decision=cancel" }, valid, 400},
		{"bare query", func(r *http.Request) { r.URL.ForceQuery = true }, valid, 400},
		{"two content types", func(r *http.Request) { r.Header.Add("Content-Type", "text/plain") }, valid, 400},
		{"multipart", func(r *http.Request) { r.Header.Set("Content-Type", "multipart/form-data") }, valid, 400},
		{"two decisions", nil, valid + "&decision=cancel", 400},
		{"extra field", nil, valid + "&extra=1", 400},
		{"unknown decision", nil, formBody("approve", digest), 400},
		{"no csrf", nil, "decision=confirm&digest=" + digest, 400},
		{"oversize", nil, valid + "&pad=" + strings.Repeat("a", 5000), 400},
		{"wrong csrf", nil, "csrf=other&decision=confirm&digest=" + digest, 403},
		{"stale digest", nil, valid, 409},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newPageFixture()
			r := postRequest(tc.body)
			if tc.change != nil {
				tc.change(r)
			}
			got := serve(f.mux(t), r)
			if got.Code != tc.status || f.confirmed || f.cancelled {
				t.Fatalf("status=%d confirmed=%v cancelled=%v, want %d and no change",
					got.Code, f.confirmed, f.cancelled, tc.status)
			}
		})
	}

	t.Run("cross-origin GET", func(t *testing.T) {
		r := getRequest()
		r.Header.Set("Origin", "https://evil.example")
		if got := serve(newPageFixture().mux(t), r); got.Code != http.StatusForbidden {
			t.Fatalf("status = %d, want 403", got.Code)
		}
	})
	t.Run("HEAD", func(t *testing.T) {
		r := httptest.NewRequest(http.MethodHead, testOrigin+"/approve/approval-1", nil)
		if got := serve(newPageFixture().mux(t), r); got.Code != http.StatusMethodNotAllowed {
			t.Fatalf("status = %d, want 405", got.Code)
		}
	})
}

func TestPageSeparatesRefusedFromUnavailable(t *testing.T) {
	denied := identity.Deny("").Err()
	broken := errors.New("provider-secret")
	cases := []struct {
		name   string
		change func(*pageFixture)
		post   bool
		status int
	}{
		{"no session", func(f *pageFixture) { f.authErr = identity.Unauthenticated().Err() }, false, 401},
		{"session provider down", func(f *pageFixture) { f.authErr = broken }, false, 503},
		{"grant revoked", func(f *pageFixture) { f.grantErr = denied }, false, 403},
		{"grant provider down", func(f *pageFixture) { f.grantErr = identity.Unavailable().Err() }, false, 503},
		{"grant revoked before confirm", func(f *pageFixture) { f.grantErr = denied }, true, 403},
		{"csrf refused", func(f *pageFixture) { f.csrfErr = denied }, true, 403},
		{"csrf provider down", func(f *pageFixture) { f.csrfErr = broken }, true, 503},
		{"csrf issue fails", func(f *pageFixture) { f.issueErr = broken }, false, 503},
		{"projection fails", func(f *pageFixture) { f.projectErr = broken }, false, 503},
		{"projection without target", func(f *pageFixture) { f.review.Target = "" }, false, 503},
		{"approval gone", func(f *pageFixture) { f.pendingErr = ErrNotFound }, false, 404},
		{"store down", func(f *pageFixture) { f.pendingErr = broken }, false, 503},
		{"state changed", func(f *pageFixture) { f.changeErr = ErrNotFound }, true, 409},
		{"write fails", func(f *pageFixture) { f.changeErr = broken }, true, 503},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newPageFixture()
			tc.change(f)
			r := getRequest()
			if tc.post {
				r = postRequest(formBody("confirm", reviewDigest(f.approval, f.input)))
			}
			got := serve(f.mux(t), r)
			if got.Code != tc.status || f.confirmed {
				t.Fatalf("status=%d confirmed=%v, want %d and unconfirmed", got.Code, f.confirmed, tc.status)
			}
			if strings.Contains(got.Body.String(), "provider-secret") {
				t.Fatal("response exposes provider error")
			}
		})
	}
}

func TestNewPageConfig(t *testing.T) {
	cases := []struct {
		name   string
		change func(*PageConfig)
		ok     bool
	}{
		{"default", func(*PageConfig) {}, true},
		{"custom port", func(c *PageConfig) { c.Origin = "https://app.example:8443" }, true},
		{"http", func(c *PageConfig) { c.Origin = "http://app.example" }, false},
		{"trailing slash", func(c *PageConfig) { c.Origin += "/" }, false},
		{"default port", func(c *PageConfig) { c.Origin += ":443" }, false},
		{"zero port", func(c *PageConfig) { c.Origin += ":0" }, false},
		{"out-of-range port", func(c *PageConfig) { c.Origin += ":65536" }, false},
		{"noncanonical port", func(c *PageConfig) { c.Origin += ":0443" }, false},
		{"empty port", func(c *PageConfig) { c.Origin += ":" }, false},
		{"uppercase host", func(c *PageConfig) { c.Origin = "https://App.example" }, false},
		{"path", func(c *PageConfig) { c.Origin += "/approve" }, false},
		{"user", func(c *PageConfig) { c.Origin = "https://u@app.example" }, false},
		{"query", func(c *PageConfig) { c.Origin += "?" }, false},
		{"no host", func(c *PageConfig) { c.Origin = "https://" }, false},
		{"no application", func(c *PageConfig) { c.Application = "" }, false},
		{"no audience", func(c *PageConfig) { c.Audience = "" }, false},
		{"no grant check", func(c *PageConfig) { c.CheckGrant = nil }, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			config := newPageFixture().config()
			tc.change(&config)
			if _, err := NewPage(config); (err == nil) != tc.ok {
				t.Fatalf("NewPage error = %v, want ok=%v", err, tc.ok)
			}
		})
	}
}

// pageFixture is an in-memory store plus the page's callbacks.
type pageFixture struct {
	approval  Approval
	input     []byte
	principal identity.Principal
	review    Review

	authErr, grantErr, csrfErr, issueErr, projectErr, pendingErr, changeErr error

	checked              []Approval
	projected            bool
	confirmed, cancelled bool
}

func newPageFixture() *pageFixture {
	input := []byte(`{"body":"private-secret-marker"}`)
	return &pageFixture{
		approval: Approval{
			ID: "approval-1",
			Key: rpc.ReplayKey{Application: "feed-app", Tenant: "tenant-1", Issuer: "issuer-1", Subject: "user-1",
				Client: "<client>", Delegation: "delegation-1", Method: "/feed.Post", OperationID: "operation-1"},
			GrantID: "grant-1", Revision: 3, Digest: sha256.Sum256(input), ExpiresAt: time.Now().Add(time.Minute),
		},
		input: input,
		// The signed-in user: no client, grant or revision.
		principal: identity.Principal{Audience: "feed", Tenant: "tenant-1", Issuer: "issuer-1", Subject: "user-1",
			ExpiresAt: time.Now().Add(time.Hour)},
		review: Review{Title: "<Post>", Target: "https://target.example/feeds/7", Summary: "<script>safe</script>"},
	}
}

func (f *pageFixture) Pending(_ context.Context, id string) (Approval, []byte, error) {
	if f.pendingErr != nil {
		return Approval{}, nil, f.pendingErr
	}
	if id != f.approval.ID || f.confirmed || f.cancelled {
		return Approval{}, nil, ErrNotFound
	}
	return f.approval, append([]byte(nil), f.input...), nil
}

func (f *pageFixture) Confirm(_ context.Context, a Approval) error {
	return f.change(a, &f.confirmed)
}

func (f *pageFixture) Cancel(_ context.Context, a Approval) error {
	return f.change(a, &f.cancelled)
}

func (f *pageFixture) change(a Approval, done *bool) error {
	if f.changeErr != nil {
		return f.changeErr
	}
	if a != f.approval || f.confirmed || f.cancelled {
		return ErrNotFound
	}
	*done = true
	return nil
}

func (f *pageFixture) config() PageConfig {
	return PageConfig{
		Store: f, Origin: testOrigin, Application: "feed-app", Audience: "feed",
		Authenticate: func(context.Context, *http.Request) (identity.Principal, error) {
			return f.principal, f.authErr
		},
		CheckGrant: func(_ context.Context, _ identity.Principal, a Approval) error {
			f.checked = append(f.checked, a)
			return f.grantErr
		},
		IssueCSRF: func(context.Context, *http.Request) (string, error) { return "session-csrf", f.issueErr },
		ValidateCSRF: func(_ context.Context, _ *http.Request, token string) error {
			if f.csrfErr == nil && token != "session-csrf" {
				return identity.Deny("").Err()
			}
			return f.csrfErr
		},
		ProjectReview: func(context.Context, Approval, []byte) (Review, error) {
			f.projected = true
			return f.review, f.projectErr
		},
	}
}

func (f *pageFixture) mux(t *testing.T) *http.ServeMux {
	t.Helper()
	handler, err := NewPage(f.config())
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	mux.Handle("GET /approve/{id}", handler)
	mux.Handle("POST /approve/{id}", handler)
	return mux
}

func serve(h http.Handler, r *http.Request) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return w
}

func getRequest() *http.Request {
	return httptest.NewRequest(http.MethodGet, testOrigin+"/approve/approval-1", nil)
}

func postRequest(body string) *http.Request {
	r := httptest.NewRequest(http.MethodPost, testOrigin+"/approve/approval-1", strings.NewReader(body))
	r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	r.Header.Set("Origin", testOrigin)
	return r
}

func formBody(choice, digest string) string {
	return url.Values{"csrf": {"session-csrf"}, "decision": {choice}, "digest": {digest}}.Encode()
}

func shownDigest(t *testing.T, body string) string {
	t.Helper()
	match := digestField.FindStringSubmatch(body)
	if match == nil {
		t.Fatalf("page has no review digest: %s", body)
	}
	return match[1]
}
