// Package object provides scoped, verified object upload and download flows.
package object

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"mime"
	"net/http"
	"net/netip"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/monstercameron/GoWebFrameWire/identity"
)

var (
	// ErrInvalidArgument identifies an invalid object request or configuration.
	ErrInvalidArgument = errors.New("object: invalid argument")
	// ErrNotFound identifies an absent or out-of-scope upload or object.
	ErrNotFound = errors.New("object: not found")
	// ErrExpired identifies an expired upload intent or signed URL request.
	ErrExpired = errors.New("object: expired")
	// ErrVerification identifies a provider result that does not match upload intent.
	ErrVerification = errors.New("object: upload verification failed")
	// ErrProvider identifies a provider failure without exposing provider details.
	ErrProvider = errors.New("object: provider operation failed")
)

// Upload is a short-lived PUT capability. ExpiresAt is the signer's actual
// expiry, SignedHeaders names the request headers included in its signature,
// and URL is secret and must not be logged.
type Upload struct {
	ID            string
	Method        string
	URL           *url.URL
	Header        http.Header
	SignedHeaders []string
	ExpiresAt     time.Time
}

// VerifiedUpload describes immutable metadata observed by the provider after PUT.
type VerifiedUpload struct {
	Size      int64
	MediaType string
	Version   string
}

// Signer is the provider boundary. SignUpload must issue a short-lived PUT
// capability for a create-only PUT with fixed size and media type. Signing must never
// mutate storage. Both URLs must expire by expiresAt. VerifyUpload must
// inspect stored metadata and return a version that DownloadURL can pin.
// DeleteStaging removes an abandoned staging key and must succeed when the key
// is already absent so cleanup can retry after an uncertain result. Reject
// providers that cannot guarantee these properties.
type Signer interface {
	SignUpload(ctx context.Context, key string, size int64, mediaType string, expiresAt time.Time) (Upload, error)
	VerifyUpload(ctx context.Context, key string) (VerifiedUpload, error)
	DownloadURL(ctx context.Context, key, version string, expiresAt time.Time) (*url.URL, error)
	DeleteStaging(ctx context.Context, key string) error
}

// Scope binds an upload or object to the verified caller that created it.
// A revision or grant change prevents issuing new capabilities for this scope.
// Existing signed URLs remain usable until their own expiry.
type Scope struct {
	Audience  string
	Tenant    string
	Issuer    string
	Subject   string
	ClientID  string
	GrantID   string
	Revision  uint64
	Delegated bool
}

// Intent records the exact expected upload before a signed URL is returned.
type Intent struct {
	ID         string
	StagingKey string
	Scope      Scope
	Resource   string
	Size       int64
	MediaType  string
	ExpiresAt  time.Time
}

// Object is a verified immutable object handle scoped to its owner.
type Object struct {
	ID        string
	Scope     Scope
	Resource  string
	Key       string
	Version   string
	Size      int64
	MediaType string
}

// Repository atomically saves intents, consumes completed intents and stores
// immutable object metadata. Implementations must be safe for concurrent use.
// Never reuse a staging key. Use authoritative time at the write boundary
// so a delayed call cannot complete an expired intent.
type Repository interface {
	CreateIntent(ctx context.Context, intent Intent) error
	Intent(ctx context.Context, id string) (Intent, error)
	// Complete atomically rejects expired or cleanup-claimed intents, mismatched
	// object metadata and duplicate object IDs, then consumes a live intent into
	// the immutable object record. Intent and Object return ErrNotFound for misses.
	Complete(ctx context.Context, intentID string, object Object, now time.Time) error
	Object(ctx context.Context, id string) (Object, error)
	// ClaimExpired atomically leases at most limit expired intents to owner.
	// Claims must be durable and exclude Complete until deleted or released.
	ClaimExpired(ctx context.Context, now time.Time, limit int, owner string, leaseUntil time.Time) ([]Intent, error)
	DeleteClaimedIntent(ctx context.Context, id, owner string) error
	ReleaseExpiredClaim(ctx context.Context, id, owner string) error
}

// Config contains limits and the authorization audience for one object service.
// Now and NewID default to time.Now and a cryptographically random identifier.
// Overrides must be concurrency-safe and IDs must be unique and unpredictable.
type Config struct {
	Audience     string
	MaxSize      int64
	MaxTTL       time.Duration
	CleanupBatch int
	CleanupLease time.Duration
	Authorizer   identity.Authorizer[string]
	Now          func() time.Time
	NewID        func() (string, error)
}

// Service manages scoped upload intents and verified immutable objects.
type Service struct {
	signer Signer
	repo   Repository
	cfg    Config
	start  identity.Operation
	finish identity.Operation
	read   identity.Operation
}

// New validates dependencies and declares the operations evaluated by the
// supplied Wire authorizer. The signer must bind PUT constraints and pin versions.
func New(signer Signer, repo Repository, cfg Config) (*Service, error) {
	if signer == nil || repo == nil || cfg.Authorizer == nil || strings.TrimSpace(cfg.Audience) == "" || cfg.MaxSize <= 0 || cfg.MaxTTL <= 0 {
		return nil, ErrInvalidArgument
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.NewID == nil {
		cfg.NewID = randomID
	}
	if cfg.CleanupBatch <= 0 {
		cfg.CleanupBatch = 100
	}
	if cfg.CleanupLease <= 0 {
		cfg.CleanupLease = time.Minute
	}
	start, err := identity.NewOperation("object.upload.start")
	if err != nil {
		return nil, err
	}
	finish, err := identity.NewOperation("object.upload.complete")
	if err != nil {
		return nil, err
	}
	read, err := identity.NewOperation("object.download")
	if err != nil {
		return nil, err
	}
	return &Service{signer: signer, repo: repo, cfg: cfg, start: start, finish: finish, read: read}, nil
}

// Start authorizes the logical resource and creates a constrained signed PUT.
// The intent is durable before the capability is returned to the caller.
func (s *Service) Start(ctx context.Context, resource string, size int64, mediaType string, ttl time.Duration) (Upload, error) {
	caller, err := s.caller(ctx)
	if err != nil {
		return Upload{}, err
	}
	if strings.TrimSpace(resource) == "" || size <= 0 || size > s.cfg.MaxSize || !validMediaType(mediaType) || ttl <= 0 || ttl > s.cfg.MaxTTL {
		return Upload{}, ErrInvalidArgument
	}
	if err := s.authorize(ctx, caller, s.start, resource); err != nil {
		return Upload{}, err
	}
	id, err := s.cfg.NewID()
	if err != nil || id == "" {
		return Upload{}, ErrProvider
	}
	key, err := s.cfg.NewID()
	if err != nil || key == "" || key == id {
		return Upload{}, ErrProvider
	}
	expiresAt := s.deadline(caller, ttl)
	intent := Intent{ID: id, StagingKey: key, Scope: scopeOf(caller), Resource: resource, Size: size, MediaType: mediaType}
	upload, err := s.signer.SignUpload(ctx, key, size, mediaType, expiresAt)
	if err != nil {
		return Upload{}, ErrProvider
	}
	if upload.Method != http.MethodPut || !validSignedURL(upload.URL) || !upload.ExpiresAt.After(s.cfg.Now()) || upload.ExpiresAt.After(expiresAt) ||
		!exactHeader(upload.Header, "Content-Type", mediaType) || !exactHeader(upload.Header, "Content-Length", strconv.FormatInt(size, 10)) ||
		!hasSignedHeader(upload.SignedHeaders, "Content-Type") || !hasSignedHeader(upload.SignedHeaders, "Content-Length") {
		return Upload{}, ErrProvider
	}
	intent.ExpiresAt = upload.ExpiresAt
	if err := s.repo.CreateIntent(ctx, intent); err != nil {
		// An ambiguous save or duplicate key never authorizes deleting data.
		return Upload{}, ErrProvider
	}
	if err := ctx.Err(); err != nil {
		return Upload{}, err
	}
	if !s.cfg.Now().Before(upload.ExpiresAt) {
		return Upload{}, ErrExpired
	}
	upload.ID = id
	upload.Header = upload.Header.Clone()
	upload.SignedHeaders = append([]string(nil), upload.SignedHeaders...)
	return upload, nil
}

// Complete reauthorizes the caller, verifies provider-observed metadata and
// atomically consumes the intent into an immutable object record.
func (s *Service) Complete(ctx context.Context, id string) (Object, error) {
	caller, err := s.caller(ctx)
	if err != nil {
		return Object{}, err
	}
	if id == "" {
		return Object{}, ErrInvalidArgument
	}
	intent, err := s.repo.Intent(ctx, id)
	if errors.Is(err, ErrNotFound) {
		return Object{}, ErrNotFound
	}
	if err != nil || intent.ID != id || intent.StagingKey == "" {
		return Object{}, ErrProvider
	}
	if scopeOf(caller) != intent.Scope {
		return Object{}, ErrNotFound
	}
	if err := s.authorize(ctx, caller, s.finish, intent.Resource); err != nil {
		return Object{}, err
	}
	if !s.cfg.Now().Before(intent.ExpiresAt) {
		return Object{}, ErrExpired
	}
	actual, err := s.signer.VerifyUpload(ctx, intent.StagingKey)
	if err != nil {
		return Object{}, ErrProvider
	}
	if strings.TrimSpace(actual.Version) == "" || actual.Size != intent.Size || actual.MediaType != intent.MediaType {
		return Object{}, ErrVerification
	}
	if !s.cfg.Now().Before(intent.ExpiresAt) {
		return Object{}, ErrExpired
	}
	objectID, err := s.cfg.NewID()
	if err != nil || objectID == "" {
		return Object{}, ErrProvider
	}
	obj := Object{ID: objectID, Scope: intent.Scope, Resource: intent.Resource, Key: intent.StagingKey, Version: actual.Version, Size: actual.Size, MediaType: actual.MediaType}
	if err := ctx.Err(); err != nil {
		return Object{}, err
	}
	if err := s.repo.Complete(ctx, id, obj, s.cfg.Now()); err != nil {
		if errors.Is(err, ErrExpired) {
			return Object{}, ErrExpired
		}
		if errors.Is(err, ErrNotFound) {
			return Object{}, ErrNotFound
		}
		return Object{}, ErrProvider
	}
	return obj, nil
}

// Download reauthorizes the object scope and requests a URL for only its
// immutable verified version.
func (s *Service) Download(ctx context.Context, id string, ttl time.Duration) (*url.URL, error) {
	if ttl <= 0 || ttl > s.cfg.MaxTTL {
		return nil, ErrInvalidArgument
	}
	caller, err := s.caller(ctx)
	if err != nil {
		return nil, err
	}
	if id == "" {
		return nil, ErrInvalidArgument
	}
	obj, err := s.repo.Object(ctx, id)
	if errors.Is(err, ErrNotFound) {
		return nil, ErrNotFound
	}
	if err != nil || obj.ID != id || obj.Key == "" {
		return nil, ErrProvider
	}
	if scopeOf(caller) != obj.Scope {
		return nil, ErrNotFound
	}
	if err := s.authorize(ctx, caller, s.read, obj.Resource); err != nil {
		return nil, err
	}
	if strings.TrimSpace(obj.Version) == "" {
		return nil, ErrVerification
	}
	expiresAt := s.deadline(caller, ttl)
	u, err := s.signer.DownloadURL(ctx, obj.Key, obj.Version, expiresAt)
	if err != nil {
		return nil, ErrProvider
	}
	if !validSignedURL(u) {
		return nil, ErrProvider
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !s.cfg.Now().Before(expiresAt) {
		return nil, ErrExpired
	}
	return u, nil
}

// Cleanup removes expired abandoned staging objects and their intents.
// Provider errors remain generic; a failed deletion leaves its intent for retry.
func (s *Service) Cleanup(ctx context.Context) error {
	now := s.cfg.Now()
	owner, err := s.cfg.NewID()
	if err != nil || owner == "" {
		return ErrProvider
	}
	items, err := s.repo.ClaimExpired(ctx, now, s.cfg.CleanupBatch, owner, now.Add(s.cfg.CleanupLease))
	if err != nil {
		return ErrProvider
	}
	if len(items) > s.cfg.CleanupBatch {
		return ErrProvider
	}
	for _, intent := range items {
		if intent.ID == "" || intent.StagingKey == "" || intent.ExpiresAt.IsZero() || now.Before(intent.ExpiresAt) {
			return ErrProvider
		}
	}
	for i, intent := range items {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := s.signer.DeleteStaging(ctx, intent.StagingKey); err != nil {
			s.releaseCleanupClaims(ctx, items[i:], owner)
			return ErrProvider
		}
		if err := s.repo.DeleteClaimedIntent(ctx, intent.ID, owner); err != nil {
			s.releaseCleanupClaims(ctx, items[i:], owner)
			return ErrProvider
		}
	}
	return nil
}

func (s *Service) releaseCleanupClaims(ctx context.Context, items []Intent, owner string) {
	for _, intent := range items {
		// A failed release is recovered when the durable claim lease expires.
		_ = s.repo.ReleaseExpiredClaim(ctx, intent.ID, owner)
	}
}

func validSignedURL(u *url.URL) bool {
	if u == nil || strings.ContainsAny(u.RawQuery, "\r\n#") || !u.IsAbs() || u.Scheme != "https" || u.User != nil || u.Opaque != "" || u.Fragment != "" || strings.ContainsAny(u.Host, "\r\n\t /\\%@") {
		return false
	}
	host := u.Host
	if strings.HasPrefix(host, "[") {
		end := strings.IndexByte(host, ']')
		if end < 0 {
			return false
		}
		a, err := netip.ParseAddr(host[1:end])
		if err != nil || !a.Is6() || a.Zone() != "" {
			return false
		}
		if end+1 < len(host) && (host[end+1] != ':' || !validPort(host[end+2:])) {
			return false
		}
		return true
	}
	name := host
	if colon := strings.LastIndexByte(host, ':'); colon >= 0 {
		if strings.Contains(host[:colon], ":") || !validPort(host[colon+1:]) {
			return false
		}
		name = host[:colon]
	}
	if name == "" || len(name) > 253 {
		return false
	}
	for _, label := range strings.Split(name, ".") {
		if label == "" || len(label) > 63 || label[0] == '-' || label[len(label)-1] == '-' {
			return false
		}
		for _, r := range label {
			if !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '-') {
				return false
			}
		}
	}
	return true
}

func validPort(value string) bool {
	port, err := strconv.ParseUint(value, 10, 16)
	return len(value) <= 5 && err == nil && port > 0
}

func exactHeader(h http.Header, name, value string) bool {
	for k := range h {
		if k != name && strings.EqualFold(k, name) {
			return false
		}
	}
	return len(h[name]) == 1 && h[name][0] == value
}

func hasSignedHeader(headers []string, name string) bool {
	for _, header := range headers {
		if strings.EqualFold(header, name) {
			return true
		}
	}
	return false
}

func (s *Service) caller(ctx context.Context) (identity.Principal, error) {
	p, ok := identity.From(ctx)
	if !ok || p.Audience != s.cfg.Audience || p.Tenant == "" || p.Subject == "" {
		return identity.Principal{}, identity.Unauthenticated().Err()
	}
	if err := ctx.Err(); err != nil {
		return identity.Principal{}, err
	}
	return p, nil
}

func (s *Service) deadline(p identity.Principal, ttl time.Duration) time.Time {
	end := s.cfg.Now().Add(ttl)
	if end.After(p.ExpiresAt) {
		return p.ExpiresAt
	}
	return end
}

func (s *Service) authorize(ctx context.Context, p identity.Principal, op identity.Operation, resource string) error {
	return identity.Require(ctx, op, identity.Resource[string]{Tenant: p.Tenant, Value: resource}, s.cfg.Authorizer)
}

func scopeOf(p identity.Principal) Scope {
	return Scope{Audience: p.Audience, Tenant: p.Tenant, Issuer: p.Issuer, Subject: p.Subject, ClientID: p.ClientID, GrantID: p.GrantID, Revision: p.Revision, Delegated: p.Delegated}
}

func validMediaType(value string) bool {
	if value == "" || strings.TrimSpace(value) != value || strings.ContainsAny(value, "\r\n") {
		return false
	}
	typ, _, err := mime.ParseMediaType(value)
	return err == nil && strings.Contains(typ, "/") && !strings.Contains(typ, "*")
}

func randomID() (string, error) {
	var data [24]byte
	if _, err := rand.Read(data[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(data[:]), nil
}
