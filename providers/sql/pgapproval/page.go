package pgapproval

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"html/template"
	"mime"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/monstercameron/GoWebFrameWerks/rpc"
	"github.com/monstercameron/GoWebFrameWire/identity"
)

// PageStore is the pending-approval surface required by NewPage. Confirm
// and Cancel must change state only if the whole binding still matches, and
// return ErrNotFound when it does not.
type PageStore interface {
	Pending(context.Context, string) (Approval, []byte, error)
	Confirm(context.Context, Approval) error
	Cancel(context.Context, Approval) error
}

// Review is the application's projection of the reviewed input. All fields are
// required and escaped. Target must name the exact resource being changed. The
// page adds the requesting client and procedure from the approval itself.
type Review struct {
	Title   string
	Target  string
	Summary string
}

// PageConfig configures a private approval handler. All fields are required.
//
// Callbacks report a refusal with an error that has an HTTPStatus of 401 or
// 403, such as identity.Deny("").Err(). The page treats every other error as an
// unavailable provider and answers 503.
type PageConfig struct {
	Store PageStore
	// Origin is the public HTTPS origin, such as "https://app.example". The
	// request Host must match it, so a proxy must preserve the public Host.
	Origin string
	// Application is the approval's Key.Application value.
	Application string
	// Audience is the audience of the signed-in user's application session.
	Audience string
	// Authenticate verifies the user's own session, never a delegated token.
	Authenticate func(context.Context, *http.Request) (identity.Principal, error)
	// CheckGrant receives the signed-in user and the exact approval. It must
	// verify that the approval's client, delegation, method, grant and
	// revision are still authorized; the user's session does not carry them.
	CheckGrant func(context.Context, identity.Principal, Approval) error
	// IssueCSRF and ValidateCSRF must bind tokens to the user's session.
	IssueCSRF     func(context.Context, *http.Request) (string, error)
	ValidateCSRF  func(context.Context, *http.Request, string) error
	ProjectReview func(context.Context, Approval, []byte) (Review, error)
}

// NewPage returns a private, SSR-only approval handler. Mount it on a route
// that supplies the approval ID as the "id" path value, such as
// "GET /approve/{id}" and "POST /approve/{id}". The caller must keep this
// route out of any shell fallback.
func NewPage(config PageConfig) (http.Handler, error) {
	if config.Store == nil || config.Application == "" || config.Audience == "" ||
		config.Authenticate == nil || config.CheckGrant == nil || config.IssueCSRF == nil ||
		config.ValidateCSRF == nil || config.ProjectReview == nil {
		return nil, errors.New("pgapproval: incomplete approval page configuration")
	}
	// Browsers send a lowercase origin without the default port, so any other
	// spelling would never match.
	u, err := url.Parse(config.Origin)
	if err != nil || u.Hostname() == "" || config.Origin != "https://"+u.Host ||
		u.Host != strings.ToLower(u.Host) || strings.HasSuffix(u.Host, ":") || u.Port() == "443" {
		return nil, errors.New("pgapproval: origin must be a canonical HTTPS origin")
	}
	if port := u.Port(); port != "" {
		n, err := strconv.ParseUint(port, 10, 16)
		if err != nil || n == 0 || strconv.FormatUint(n, 10) != port {
			return nil, errors.New("pgapproval: invalid public port")
		}
	}
	return &pageHandler{config: config, host: u.Host}, nil
}

type pageHandler struct {
	config PageConfig
	host   string
}

type pageData struct {
	Review Review
	Client string
	Method string
	Token  string
	Digest string
}

var approvalPage = template.Must(template.New("approval").Parse(`<!doctype html>
<html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width">
<title>{{.Review.Title}}</title><main><h1>{{.Review.Title}}</h1>
<dl><dt>Requesting client</dt><dd>{{.Client}}</dd><dt>Operation</dt><dd>{{.Method}}</dd>
<dt>Target</dt><dd>{{.Review.Target}}</dd><dt>Details</dt><dd>{{.Review.Summary}}</dd></dl>
<form method="post"><input type="hidden" name="csrf" value="{{.Token}}">
<input type="hidden" name="digest" value="{{.Digest}}">
<button name="decision" value="confirm">Confirm</button>
<button name="decision" value="cancel">Cancel</button></form></main></html>`))

// decision is a validated POST body.
type decision struct {
	confirm bool
	digest  string
}

func (h *pageHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	header := w.Header()
	header.Set("Cache-Control", "private, no-store")
	header.Set("Content-Security-Policy", "default-src 'none'; form-action 'self'; base-uri 'none'; frame-ancestors 'none'")
	// Keep the approval ID out of referrers. "no-referrer" would also turn the
	// form's Origin header into "null", which the POST check rejects.
	header.Set("Referrer-Policy", "strict-origin")
	header.Set("X-Content-Type-Options", "nosniff")
	if r.Method != http.MethodGet && r.Method != http.MethodPost {
		header.Set("Allow", "GET, POST")
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if r.Host != h.host {
		http.Error(w, "invalid host", http.StatusMisdirectedRequest)
		return
	}
	// A navigation may omit Origin. A form post may not.
	origins := r.Header.Values("Origin")
	if len(origins) > 1 || len(origins) == 1 && origins[0] != h.config.Origin ||
		len(origins) == 0 && r.Method == http.MethodPost {
		http.Error(w, "invalid origin", http.StatusForbidden)
		return
	}
	if r.URL.RawQuery != "" || r.URL.ForceQuery {
		http.Error(w, "invalid approval request", http.StatusBadRequest)
		return
	}
	id := r.PathValue("id")
	if id == "" || len(id) > 1024 || strings.TrimSpace(id) != id {
		http.NotFound(w, r)
		return
	}
	principal, ok := h.authenticate(w, r)
	if !ok {
		return
	}
	var post decision
	if r.Method == http.MethodPost {
		if post, ok = h.readDecision(w, r); !ok {
			return
		}
	}

	approval, input, err := h.config.Store.Pending(r.Context(), id)
	switch {
	case errors.Is(err, ErrNotFound):
		http.NotFound(w, r)
		return
	case err != nil:
		unavailable(w)
		return
	case !h.matches(id, approval, principal):
		http.NotFound(w, r)
		return
	case validate(approval) != nil || rpc.ReplayDigest(input) != approval.Digest:
		unavailable(w)
		return
	case !time.Now().Before(approval.ExpiresAt):
		http.NotFound(w, r)
		return
	}
	if err := h.config.CheckGrant(r.Context(), principal, approval); err != nil {
		refuse(w, err)
		return
	}
	digest := reviewDigest(approval, input)
	if r.Method == http.MethodGet {
		h.render(w, r, approval, input, digest)
		return
	}
	if subtle.ConstantTimeCompare([]byte(post.digest), []byte(digest)) != 1 {
		http.Error(w, "stale approval", http.StatusConflict)
		return
	}
	change := h.config.Store.Cancel
	if post.confirm {
		change = h.config.Store.Confirm
	}
	switch err := change(r.Context(), approval); {
	case errors.Is(err, ErrNotFound):
		http.Error(w, "approval is no longer pending", http.StatusConflict)
	case err != nil:
		unavailable(w)
	default:
		// Replace the review form so the browser does not invite a second POST.
		message := "Request cancelled."
		if post.confirm {
			message = "Request approved. Return to the requesting app to continue."
		}
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		// A disconnected client cannot receive a second response.
		_, _ = w.Write([]byte(`<!doctype html><html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width"><title>Review complete</title><main><h1>Review complete</h1><p>` + message + `</p></main></html>`))
	}
}

// authenticate accepts only the user's own application identity. A request
// with an Authorization header is rejected before any provider sees it.
func (h *pageHandler) authenticate(w http.ResponseWriter, r *http.Request) (identity.Principal, bool) {
	if len(r.Header.Values("Authorization")) != 0 {
		http.Error(w, "authentication required", http.StatusUnauthorized)
		return identity.Principal{}, false
	}
	p, err := h.config.Authenticate(r.Context(), r)
	if err != nil {
		refuse(w, err)
		return identity.Principal{}, false
	}
	if p.Delegated {
		http.Error(w, "approval is not authorized", http.StatusForbidden)
		return identity.Principal{}, false
	}
	if p.Audience != h.config.Audience || p.Issuer == "" || p.Subject == "" || p.Tenant == "" ||
		!time.Now().Before(p.ExpiresAt) {
		http.Error(w, "authentication required", http.StatusUnauthorized)
		return identity.Principal{}, false
	}
	return p, true
}

// matches reports whether approval belongs to this application and to the
// signed-in user. Client, grant and revision describe the agent, not the user,
// and are left to CheckGrant.
func (h *pageHandler) matches(id string, approval Approval, p identity.Principal) bool {
	k := approval.Key
	return approval.ID == id && k.Application == h.config.Application &&
		k.Tenant == p.Tenant && k.Issuer == p.Issuer && k.Subject == p.Subject
}

// readDecision parses an unambiguous, CSRF-protected form before the store is
// consulted.
func (h *pageHandler) readDecision(w http.ResponseWriter, r *http.Request) (decision, bool) {
	invalid := func() (decision, bool) {
		http.Error(w, "invalid approval request", http.StatusBadRequest)
		return decision{}, false
	}
	types := r.Header.Values("Content-Type")
	if len(types) != 1 {
		return invalid()
	}
	mediaType, _, err := mime.ParseMediaType(types[0])
	if err != nil || mediaType != "application/x-www-form-urlencoded" {
		return invalid()
	}
	r.Body = http.MaxBytesReader(w, r.Body, 4096)
	if err := r.ParseForm(); err != nil || len(r.PostForm) != 3 || !oneValue(r.PostForm, "csrf") ||
		!oneValue(r.PostForm, "digest") || !oneValue(r.PostForm, "decision") {
		return invalid()
	}
	choice := r.PostForm.Get("decision")
	if choice != "confirm" && choice != "cancel" {
		return invalid()
	}
	if err := h.config.ValidateCSRF(r.Context(), r, r.PostForm.Get("csrf")); err != nil {
		refuse(w, err)
		return decision{}, false
	}
	return decision{confirm: choice == "confirm", digest: r.PostForm.Get("digest")}, true
}

func (h *pageHandler) render(w http.ResponseWriter, r *http.Request, approval Approval, input []byte, digest string) {
	token, err := h.config.IssueCSRF(r.Context(), r)
	if err != nil {
		refuse(w, err)
		return
	}
	review, err := h.config.ProjectReview(r.Context(), approval, input)
	if err != nil || token == "" || review.Title == "" || review.Target == "" || review.Summary == "" {
		unavailable(w)
		return
	}
	var page bytes.Buffer
	if err := approvalPage.Execute(&page, pageData{
		Review: review, Client: approval.Key.Client, Method: approval.Key.Method,
		Token: token, Digest: digest,
	}); err != nil {
		unavailable(w)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	// The only write error is a lost connection, which cannot be answered.
	_, _ = w.Write(page.Bytes())
}

// reviewDigest identifies exactly one review. It covers the whole binding and
// the input bytes, so identical posts from different clients or operations
// never share a digest. Fields are length-prefixed to keep them distinct.
func reviewDigest(approval Approval, input []byte) string {
	key := approval.Key.Digest()
	h := sha256.New()
	var n [8]byte
	for _, field := range [...][]byte{
		[]byte(approval.ID), key[:], []byte(approval.GrantID),
		binary.BigEndian.AppendUint64(nil, approval.Revision), approval.Digest[:],
		binary.BigEndian.AppendUint64(nil, uint64(canonicalExpiry(approval.ExpiresAt).UnixMicro())), input,
	} {
		binary.BigEndian.PutUint64(n[:], uint64(len(field)))
		h.Write(n[:])
		h.Write(field)
	}
	return hex.EncodeToString(h.Sum(nil))
}

// refuse answers a callback error, keeping an explicit 401 or 403 and treating
// anything else as an unavailable provider. Provider details stay private.
func refuse(w http.ResponseWriter, err error) {
	var status interface{ HTTPStatus() int }
	if errors.As(err, &status) {
		switch status.HTTPStatus() {
		case http.StatusUnauthorized:
			http.Error(w, "authentication required", http.StatusUnauthorized)
			return
		case http.StatusForbidden:
			http.Error(w, "approval is not authorized", http.StatusForbidden)
			return
		}
	}
	unavailable(w)
}

func unavailable(w http.ResponseWriter) {
	http.Error(w, "approval page unavailable", http.StatusServiceUnavailable)
}

func oneValue(values url.Values, key string) bool {
	v, ok := values[key]
	return ok && len(v) == 1 && v[0] != ""
}
