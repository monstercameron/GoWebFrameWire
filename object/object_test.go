package object

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/monstercameron/GoWebFrameWire/identity"
	"github.com/monstercameron/GoWebFrameWire/internal/authctx"
)

type allowObject struct {
	calls int
}

func (a *allowObject) Authorize(_ context.Context, _ identity.Principal, _ identity.Operation, _ identity.Resource[string]) identity.Outcome {
	a.calls++
	return identity.Allow()
}

type memoryRepo struct {
	mu      sync.Mutex
	intents map[string]Intent
	objects map[string]Object
	claims  map[string]cleanupClaim
}

type cleanupClaim struct {
	owner      string
	leaseUntil time.Time
}

func newMemoryRepo() *memoryRepo {
	return &memoryRepo{intents: make(map[string]Intent), objects: make(map[string]Object), claims: make(map[string]cleanupClaim)}
}

func (r *memoryRepo) CreateIntent(_ context.Context, intent Intent) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, exists := r.intents[intent.ID]; exists {
		return errors.New("duplicate")
	}
	r.intents[intent.ID] = intent
	return nil
}

func (r *memoryRepo) Intent(_ context.Context, id string) (Intent, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	intent, ok := r.intents[id]
	if !ok {
		return Intent{}, ErrNotFound
	}
	return intent, nil
}

func (r *memoryRepo) Complete(_ context.Context, id string, obj Object, now time.Time) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	intent, ok := r.intents[id]
	if !ok {
		return ErrNotFound
	}
	if !now.Before(intent.ExpiresAt) {
		return ErrExpired
	}
	if r.claims[id].owner != "" {
		return ErrExpired
	}
	if _, exists := r.objects[obj.ID]; exists {
		return ErrProvider
	}
	if obj.ID == "" || obj.Key != intent.StagingKey || obj.Scope != intent.Scope || obj.Resource != intent.Resource || obj.Size != intent.Size || obj.MediaType != intent.MediaType || obj.Version == "" {
		return ErrVerification
	}
	r.objects[obj.ID] = obj
	delete(r.intents, id)
	return nil
}

func (r *memoryRepo) Object(_ context.Context, id string) (Object, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	obj, ok := r.objects[id]
	if !ok {
		return Object{}, ErrNotFound
	}
	return obj, nil
}

func (r *memoryRepo) ClaimExpired(_ context.Context, now time.Time, limit int, owner string, leaseUntil time.Time) ([]Intent, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	items := make([]Intent, 0, limit)
	for _, intent := range r.intents {
		if len(items) == limit {
			break
		}
		claim := r.claims[intent.ID]
		if !now.Before(intent.ExpiresAt) && (claim.owner == "" || !now.Before(claim.leaseUntil)) {
			r.claims[intent.ID] = cleanupClaim{owner: owner, leaseUntil: leaseUntil}
			items = append(items, intent)
		}
	}
	return items, nil
}

func (r *memoryRepo) DeleteClaimedIntent(_ context.Context, id, owner string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.claims[id].owner != owner {
		return ErrNotFound
	}
	delete(r.intents, id)
	delete(r.claims, id)
	return nil
}

func (r *memoryRepo) ReleaseExpiredClaim(_ context.Context, id, owner string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.claims[id].owner == owner {
		delete(r.claims, id)
	}
	return nil
}

type memorySigner struct {
	mu            sync.Mutex
	now           func() time.Time
	sequence      int
	latest        map[string]string
	versions      map[string]VerifiedUpload
	deleted       []string
	download      []string
	downloadErr   error
	verifyStarted chan struct{}
	verifyRelease chan struct{}
	deleteStarted chan struct{}
	deleteRelease chan struct{}
	deleteErr     error
}

func newMemorySigner(now func() time.Time) *memorySigner {
	return &memorySigner{now: now, latest: make(map[string]string), versions: make(map[string]VerifiedUpload)}
}

func (s *memorySigner) SignUpload(_ context.Context, key string, size int64, mediaType string, expiresAt time.Time) (Upload, error) {
	u, _ := url.Parse("https://objects.invalid/put/" + key)
	return Upload{Method: http.MethodPut, URL: u, ExpiresAt: expiresAt, SignedHeaders: []string{"content-type", "content-length"}, Header: http.Header{
		"Content-Type":    {mediaType},
		"Content-Length":  {strconv.FormatInt(size, 10)},
		"X-Signed-Expiry": {expiresAt.Format(time.RFC3339Nano)},
	}}, nil
}

func (s *memorySigner) put(key string, size int64, mediaType string) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.sequence++
	version := fmt.Sprintf("version-%d", s.sequence)
	s.latest[key] = version
	s.versions[key+"\x00"+version] = VerifiedUpload{Size: size, MediaType: mediaType, Version: version}
	return version
}

func (s *memorySigner) VerifyUpload(_ context.Context, key string) (VerifiedUpload, error) {
	if s.verifyStarted != nil {
		close(s.verifyStarted)
		<-s.verifyRelease
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	version := s.latest[key]
	return s.versions[key+"\x00"+version], nil
}

func (s *memorySigner) DownloadURL(_ context.Context, key, version string, _ time.Time) (*url.URL, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.downloadErr != nil {
		return nil, s.downloadErr
	}
	if _, ok := s.versions[key+"\x00"+version]; !ok {
		return nil, errors.New("provider URL and credential leaked detail")
	}
	s.download = append(s.download, version)
	u, _ := url.Parse("https://objects.invalid/get/" + key + "?version=" + version)
	return u, nil
}

func (s *memorySigner) DeleteStaging(_ context.Context, key string) error {
	if s.deleteStarted != nil {
		close(s.deleteStarted)
		<-s.deleteRelease
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.deleteErr != nil {
		return s.deleteErr
	}
	s.deleted = append(s.deleted, key)
	return nil
}

func TestUploadCompletionPinsVerifiedVersionAndReauthorizes(t *testing.T) {
	now := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	clock := func() time.Time { return now }
	repo := newMemoryRepo()
	signer := newMemorySigner(clock)
	policy := &allowObject{}
	nextID := 0
	svc, err := New(signer, repo, Config{Audience: "web", MaxSize: 1024, MaxTTL: time.Minute, Authorizer: policy, Now: clock, NewID: func() (string, error) {
		nextID++
		return fmt.Sprintf("id-%d", nextID), nil
	}})
	if err != nil {
		t.Fatal(err)
	}

	ctx := callerContext("subject-a", "tenant-a")
	upload, err := svc.Start(ctx, "avatar", 8, "image/png", 30*time.Second)
	if err != nil {
		t.Fatalf("Start() error = %v, want nil", err)
	}
	if upload.Method != http.MethodPut || upload.Header.Get("Content-Type") != "image/png" || upload.Header.Get("Content-Length") != "8" {
		t.Fatalf("upload constraints = %#v, want signed PUT size and type", upload)
	}
	intent, err := repo.Intent(context.Background(), upload.ID)
	if err != nil {
		t.Fatal(err)
	}
	first := signer.put(intent.StagingKey, 8, "image/png")
	second := signer.put(intent.StagingKey, 8, "image/png") // overwrite before completion
	if first == second {
		t.Fatal("fixture versions = same, want overwrite to produce a new version")
	}
	obj, err := svc.Complete(ctx, upload.ID)
	if err != nil {
		t.Fatalf("Complete() error = %v, want nil", err)
	}
	if obj.Version != second {
		t.Fatalf("completed version = %q, want latest verified %q", obj.Version, second)
	}
	if _, err := svc.Complete(ctx, upload.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("second Complete() error = %v, want ErrNotFound for consumed intent", err)
	}
	signer.put(intent.StagingKey, 8, "image/png") // A later overwrite must not change the download.
	download, err := svc.Download(ctx, obj.ID, time.Minute)
	if err != nil {
		t.Fatalf("Download() error = %v, want nil", err)
	}
	if !strings.Contains(download.RawQuery, "version="+second) || len(signer.download) != 1 || signer.download[0] != second {
		t.Fatalf("download URL/version = %q/%v, want pinned %q", download, signer.download, second)
	}
	if policy.calls != 3 { // start, successful completion, download
		t.Fatalf("authorization calls = %d, want 3", policy.calls)
	}
}

func TestRejectsWrongScopeExpiryBadMetadataAndEmptyVersion(t *testing.T) {
	ctx := callerContext("subject-a", "tenant-a")
	other := callerContext("subject-b", "tenant-a")
	now := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	clock := func() time.Time { return now }
	newService := func(t *testing.T) (*Service, *memoryRepo, *memorySigner) {
		t.Helper()
		repo := newMemoryRepo()
		signer := newMemorySigner(clock)
		svc, err := New(signer, repo, Config{Audience: "web", MaxSize: 1024, MaxTTL: time.Minute, Authorizer: &allowObject{}, Now: clock})
		if err != nil {
			t.Fatal(err)
		}
		return svc, repo, signer
	}

	t.Run("wrong scope", func(t *testing.T) {
		svc, _, signer := newService(t)
		upload, err := svc.Start(ctx, "avatar", 8, "image/png", time.Second)
		if err != nil {
			t.Fatal(err)
		}
		intent, _ := svc.repo.Intent(ctx, upload.ID)
		signer.put(intent.StagingKey, 8, "image/png")
		if _, err := svc.Complete(other, upload.ID); !errors.Is(err, ErrNotFound) {
			t.Fatalf("Complete(other scope) error = %v, want ErrNotFound", err)
		}
	})

	t.Run("expired signed capability", func(t *testing.T) {
		svc, _, signer := newService(t)
		upload, err := svc.Start(ctx, "avatar", 8, "image/png", time.Second)
		if err != nil {
			t.Fatal(err)
		}
		intent, _ := svc.repo.Intent(ctx, upload.ID)
		signer.put(intent.StagingKey, 8, "image/png")
		now = now.Add(time.Second)
		if _, err := svc.Complete(ctx, upload.ID); !errors.Is(err, ErrExpired) {
			t.Fatalf("Complete(expired) error = %v, want ErrExpired", err)
		}
		now = now.Add(-time.Second)
	})

	t.Run("wrong actual type", func(t *testing.T) {
		svc, _, signer := newService(t)
		upload, err := svc.Start(ctx, "avatar", 8, "image/png", time.Second)
		if err != nil {
			t.Fatal(err)
		}
		intent, _ := svc.repo.Intent(ctx, upload.ID)
		signer.put(intent.StagingKey, 8, "image/jpeg")
		if _, err := svc.Complete(ctx, upload.ID); !errors.Is(err, ErrVerification) {
			t.Fatalf("Complete(wrong type) error = %v, want ErrVerification", err)
		}
	})

	t.Run("wrong actual size", func(t *testing.T) {
		svc, _, signer := newService(t)
		upload, err := svc.Start(ctx, "avatar", 8, "image/png", time.Second)
		if err != nil {
			t.Fatal(err)
		}
		intent, _ := svc.repo.Intent(ctx, upload.ID)
		signer.put(intent.StagingKey, 7, "image/png")
		if _, err := svc.Complete(ctx, upload.ID); !errors.Is(err, ErrVerification) {
			t.Fatalf("Complete(wrong size) error = %v, want ErrVerification", err)
		}
	})

	t.Run("empty immutable version", func(t *testing.T) {
		svc, repo, _ := newService(t)
		obj := Object{ID: "object", Scope: scopeOf(func() identity.Principal { p, _ := identity.From(ctx); return p }()), Resource: "avatar", Key: "stage", Size: 8, MediaType: "image/png"}
		repo.objects[obj.ID] = obj
		if _, err := svc.Download(ctx, obj.ID, time.Second); !errors.Is(err, ErrVerification) {
			t.Fatalf("Download(empty version) error = %v, want ErrVerification", err)
		}
	})

	t.Run("provider details are redacted", func(t *testing.T) {
		svc, repo, signer := newService(t)
		p, _ := identity.From(ctx)
		repo.objects["object"] = Object{ID: "object", Scope: scopeOf(p), Resource: "avatar", Key: "stage", Version: "v1"}
		signer.downloadErr = errors.New("https://private.invalid/object?credential=secret")
		_, err := svc.Download(ctx, "object", time.Second)
		if !errors.Is(err, ErrProvider) || strings.Contains(err.Error(), "private.invalid") || strings.Contains(err.Error(), "credential") {
			t.Fatalf("Download() error = %v, want redacted ErrProvider", err)
		}
	})
}

func TestCleanupDeletesExpiredStagingObjects(t *testing.T) {
	now := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	clock := func() time.Time { return now }
	repo := newMemoryRepo()
	signer := newMemorySigner(clock)
	svc, err := New(signer, repo, Config{Audience: "web", MaxSize: 1024, MaxTTL: time.Minute, Authorizer: &allowObject{}, Now: clock})
	if err != nil {
		t.Fatal(err)
	}
	ctx := callerContext("subject-a", "tenant-a")
	upload, err := svc.Start(ctx, "avatar", 8, "image/png", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	intent, _ := repo.Intent(ctx, upload.ID)
	now = now.Add(time.Second)
	if err := svc.Cleanup(ctx); err != nil {
		t.Fatalf("Cleanup() error = %v, want nil", err)
	}
	if _, err := repo.Intent(ctx, upload.ID); err == nil {
		t.Fatal("expired intent still exists after cleanup")
	}
	if len(signer.deleted) != 1 || signer.deleted[0] != intent.StagingKey {
		t.Fatalf("deleted staging keys = %v, want [%q]", signer.deleted, intent.StagingKey)
	}
}

func TestCleanupClaimPreventsCompletionDuringDelete(t *testing.T) {
	now := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	clock := func() time.Time { return now }
	repo := newMemoryRepo()
	signer := newMemorySigner(clock)
	signer.deleteStarted = make(chan struct{})
	signer.deleteRelease = make(chan struct{})
	svc, err := New(signer, repo, Config{Audience: "web", MaxSize: 1024, MaxTTL: time.Minute, Authorizer: &allowObject{}, Now: clock})
	if err != nil {
		t.Fatal(err)
	}
	ctx := callerContext("subject-a", "tenant-a")
	upload, err := svc.Start(ctx, "avatar", 8, "image/png", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	intent, err := repo.Intent(ctx, upload.ID)
	if err != nil {
		t.Fatal(err)
	}
	signer.put(intent.StagingKey, intent.Size, intent.MediaType)
	now = now.Add(time.Second)
	cleanupDone := make(chan error, 1)
	go func() { cleanupDone <- svc.Cleanup(ctx) }()
	<-signer.deleteStarted
	if _, err := svc.Complete(ctx, upload.ID); !errors.Is(err, ErrExpired) {
		t.Fatalf("Complete() during cleanup claim error = %v, want ErrExpired", err)
	}
	close(signer.deleteRelease)
	if err := <-cleanupDone; err != nil {
		t.Fatalf("Cleanup() error = %v, want nil", err)
	}
	if len(repo.objects) != 0 {
		t.Fatalf("objects after claimed cleanup = %v, want none", repo.objects)
	}
}

func TestCompleteRejectsVerificationThatCrossesExpiry(t *testing.T) {
	now := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	clock := func() time.Time { return now }
	repo := newMemoryRepo()
	signer := newMemorySigner(clock)
	signer.verifyStarted = make(chan struct{})
	signer.verifyRelease = make(chan struct{})
	svc, err := New(signer, repo, Config{Audience: "web", MaxSize: 1024, MaxTTL: time.Minute, Authorizer: &allowObject{}, Now: clock})
	if err != nil {
		t.Fatal(err)
	}
	ctx := callerContext("subject-a", "tenant-a")
	upload, err := svc.Start(ctx, "avatar", 8, "image/png", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	intent, err := repo.Intent(ctx, upload.ID)
	if err != nil {
		t.Fatal(err)
	}
	signer.put(intent.StagingKey, intent.Size, intent.MediaType)
	completeDone := make(chan error, 1)
	go func() { _, completeErr := svc.Complete(ctx, upload.ID); completeDone <- completeErr }()
	<-signer.verifyStarted
	now = now.Add(time.Second)
	close(signer.verifyRelease)
	if err := <-completeDone; !errors.Is(err, ErrExpired) {
		t.Fatalf("Complete() after slow verification error = %v, want ErrExpired", err)
	}
	if len(repo.objects) != 0 {
		t.Fatalf("objects after expired verification = %v, want none", repo.objects)
	}
}

func TestStartUsesSignerExpiryAndRequiresSignedConstraints(t *testing.T) {
	now := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	clock := func() time.Time { return now }
	repo := newMemoryRepo()
	signer := newMemorySigner(clock)
	svc, err := New(signer, repo, Config{Audience: "web", MaxSize: 1024, MaxTTL: time.Minute, Authorizer: &allowObject{}, Now: clock})
	if err != nil {
		t.Fatal(err)
	}
	ctx := callerContext("subject-a", "tenant-a")
	upload, err := svc.Start(ctx, "avatar", 8, "image/png", 30*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	intent, err := repo.Intent(ctx, upload.ID)
	if err != nil {
		t.Fatal(err)
	}
	if !intent.ExpiresAt.Equal(upload.ExpiresAt) || !intent.ExpiresAt.Equal(now.Add(30*time.Second)) {
		t.Fatalf("intent expiry = %v, upload expiry = %v, want signer expiry %v", intent.ExpiresAt, upload.ExpiresAt, now.Add(30*time.Second))
	}
	if len(upload.SignedHeaders) != 2 || !hasSignedHeader(upload.SignedHeaders, "content-type") || !hasSignedHeader(upload.SignedHeaders, "content-length") {
		t.Fatalf("signed headers = %v, want content type and length", upload.SignedHeaders)
	}
}

func TestCleanupReleasesFailedClaimForRetry(t *testing.T) {
	now := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	clock := func() time.Time { return now }
	repo := newMemoryRepo()
	signer := newMemorySigner(clock)
	svc, err := New(signer, repo, Config{Audience: "web", MaxSize: 1024, MaxTTL: time.Minute, Authorizer: &allowObject{}, Now: clock})
	if err != nil {
		t.Fatal(err)
	}
	ctx := callerContext("subject-a", "tenant-a")
	upload, err := svc.Start(ctx, "avatar", 8, "image/png", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	intent, err := repo.Intent(ctx, upload.ID)
	if err != nil {
		t.Fatal(err)
	}
	now = now.Add(time.Second)
	signer.deleteErr = errors.New("provider failure with private url")
	if err := svc.Cleanup(ctx); !errors.Is(err, ErrProvider) {
		t.Fatalf("Cleanup() error = %v, want ErrProvider", err)
	}
	repo.mu.Lock()
	claimed := repo.claims[upload.ID].owner != ""
	repo.mu.Unlock()
	if claimed {
		t.Fatal("failed cleanup retained claim, want released for retry")
	}
	signer.deleteErr = nil
	if err := svc.Cleanup(ctx); err != nil {
		t.Fatalf("Cleanup() retry error = %v, want nil", err)
	}
	if _, err := repo.Intent(ctx, upload.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Intent() after retry error = %v, want ErrNotFound", err)
	}
	if signer.deleted[len(signer.deleted)-1] != intent.StagingKey {
		t.Fatalf("deleted key = %q, want %q", signer.deleted[len(signer.deleted)-1], intent.StagingKey)
	}
}

func TestValidSignedURLRejectsUnsafeAuthorities(t *testing.T) {
	for _, raw := range []string{
		"http://objects.invalid/path",
		"https://user@objects.invalid/path",
		"https://objects.invalid:bad/path",
		"https://objects.invalid%2f.attacker.invalid/path",
		"https://objects.invalid/path#fragment",
		"https:///path",
	} {
		t.Run(raw, func(t *testing.T) {
			u, err := url.Parse(raw)
			if err == nil && validSignedURL(u) {
				t.Fatalf("validSignedURL(%q) = true, want false", raw)
			}
		})
	}
	for _, raw := range []string{"https://objects.invalid/path?sig=redacted", "https://[2001:db8::1]:443/path"} {
		t.Run(raw, func(t *testing.T) {
			u, err := url.Parse(raw)
			if err != nil || !validSignedURL(u) {
				t.Fatalf("validSignedURL(%q) = false, want true (parse error %v)", raw, err)
			}
		})
	}
}

type alteredSigner struct {
	*memorySigner
	alter func(*Upload)
}

func (a alteredSigner) SignUpload(ctx context.Context, key string, size int64, mediaType string, expiresAt time.Time) (Upload, error) {
	u, err := a.memorySigner.SignUpload(ctx, key, size, mediaType, expiresAt)
	a.alter(&u)
	return u, err
}

func TestSignerContract(t *testing.T) {
	now := time.Now()
	clock := func() time.Time { return now }
	ctx := callerContext("owner", "tenant")
	for name, alter := range map[string]func(*Upload){
		"unsigned length":  func(u *Upload) { u.SignedHeaders = u.SignedHeaders[:1] },
		"duplicate type":   func(u *Upload) { u.Header.Add("Content-Type", "text/html") },
		"duplicate length": func(u *Upload) { u.Header["content-length"] = []string{"8"} },
		"too late":         func(u *Upload) { u.ExpiresAt = u.ExpiresAt.Add(time.Second) },
		"expired":          func(u *Upload) { u.ExpiresAt = now },
		"not a PUT":        func(u *Upload) { u.Method = http.MethodPost },
	} {
		t.Run(name, func(t *testing.T) {
			repo := newMemoryRepo()
			signer := alteredSigner{newMemorySigner(clock), alter}
			svc, err := New(signer, repo, Config{Audience: "web", MaxSize: 10, MaxTTL: time.Minute, Authorizer: &allowObject{}, Now: clock})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := svc.Start(ctx, "avatar", 8, "image/png", time.Minute); !errors.Is(err, ErrProvider) {
				t.Fatalf("Start error = %v, want ErrProvider", err)
			}
			if len(repo.intents) != 0 || len(signer.deleted) != 0 {
				t.Fatal("invalid signing changed storage")
			}
		})
	}
}

func TestCredentialDeadlineAndAudience(t *testing.T) {
	now := time.Now()
	clock := func() time.Time { return now }
	p, _ := identity.From(callerContext("subject", "tenant"))
	p.ExpiresAt = now.Add(30 * time.Second)
	ctx := authctx.With(t.Context(), p)
	repo := newMemoryRepo()
	policy := &allowObject{}
	signer := newMemorySigner(clock)
	cfg := Config{Audience: "web", MaxSize: 10, MaxTTL: time.Minute, Authorizer: policy, Now: clock}
	svc, err := New(signer, repo, cfg)
	if err != nil {
		t.Fatal(err)
	}
	u, err := svc.Start(ctx, "avatar", 8, "image/png", time.Minute)
	if err != nil || !u.ExpiresAt.Equal(p.ExpiresAt) {
		t.Fatalf("Start expiry = %v, %v, want %v, nil", u.ExpiresAt, err, p.ExpiresAt)
	}
	cfg.Audience = "another"
	other, err := New(signer, repo, cfg)
	if err != nil {
		t.Fatal(err)
	}
	p.Audience = cfg.Audience
	if _, err := other.Complete(authctx.With(t.Context(), p), u.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("cross-audience completion = %v, want missing", err)
	}
	if policy.calls != 1 {
		t.Fatal("foreign resource reached application authorizer")
	}
}

func callerContext(subject, tenant string) context.Context {
	return authctx.With(context.Background(), identity.Principal{Subject: subject, Issuer: "issuer", ClientID: "browser", Tenant: tenant, Audience: "web", GrantID: "grant", Revision: 3, ExpiresAt: time.Date(2100, 1, 1, 0, 0, 0, 0, time.UTC)})
}
