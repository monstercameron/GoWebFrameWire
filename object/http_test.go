package object

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// TestHTTPSUploadCompleteDownload exercises the service against a real TLS
// object endpoint. The provider issues capabilities that bind every request
// field and keeps completed versions immutable when staging is overwritten.
func TestHTTPSUploadCompleteDownload(t *testing.T) {
	now := time.Date(2026, 12, 20, 15, 0, 0, 0, time.UTC)
	var clockMu sync.Mutex
	clock := func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return now
	}
	advance := func(d time.Duration) {
		clockMu.Lock()
		defer clockMu.Unlock()
		now = now.Add(d)
	}
	fixture := &httpsObjectFixture{now: clock, staging: make(map[string][]byte), versions: make(map[string]map[string][]byte)}
	server := httptest.NewTLSServer(http.HandlerFunc(fixture.serveHTTP))
	t.Cleanup(server.Close)
	baseURL, err := url.Parse(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	fixture.baseURL = baseURL
	fixture.client = server.Client()
	fixture.client.Timeout = 5 * time.Second

	repo := newMemoryRepo()
	policy := &allowObject{}
	sequence := 0
	svc, err := New(fixture, repo, Config{
		Audience: "web", MaxSize: 1024, MaxTTL: time.Minute,
		Authorizer: policy, Now: clock,
		NewID: func() (string, error) {
			sequence++
			return fmt.Sprintf("http-id-%d", sequence), nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx := callerContext("subject-a", "tenant-a")
	payload := []byte("image-data")
	mediaType := "image/png"
	upload, err := svc.Start(ctx, "avatar", int64(len(payload)), mediaType, 30*time.Second)
	if err != nil {
		t.Fatalf("Start() error = %v, want nil", err)
	}
	intent, err := repo.Intent(ctx, upload.ID)
	if err != nil {
		t.Fatal(err)
	}

	// A valid token cannot be reused with another method, media type, or size.
	for _, tc := range []struct {
		name        string
		method      string
		contentType string
		body        []byte
	}{
		{name: "wrong method", method: http.MethodGet, contentType: mediaType, body: payload},
		{name: "wrong media type", method: http.MethodPut, contentType: "text/plain", body: payload},
		{name: "wrong length", method: http.MethodPut, contentType: mediaType, body: append(append([]byte(nil), payload...), '!')},
	} {
		t.Run(tc.name, func(t *testing.T) {
			resp := fixture.request(t, tc.method, upload.URL, tc.contentType, tc.body)
			resp.Body.Close()
			if resp.StatusCode != http.StatusForbidden {
				t.Fatalf("invalid signed upload status = %d, want %d", resp.StatusCode, http.StatusForbidden)
			}
		})
	}

	resp := fixture.request(t, http.MethodPut, upload.URL, mediaType, payload)
	resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("PUT status = %d, want %d", resp.StatusCode, http.StatusCreated)
	}
	resp = fixture.request(t, http.MethodPut, upload.URL, mediaType, payload)
	resp.Body.Close()
	if resp.StatusCode != http.StatusPreconditionFailed {
		t.Fatalf("repeated PUT = %d, want 412", resp.StatusCode)
	}
	obj, err := svc.Complete(ctx, upload.ID)
	if err != nil {
		t.Fatalf("Complete() error = %v, want nil", err)
	}
	completedVersion := obj.Version

	// Replacing staging after completion must not alter the stored version.
	fixture.overwrite(t, intent.StagingKey, []byte("replacement"), mediaType)
	downloadURL, err := svc.Download(ctx, obj.ID, time.Minute)
	if err != nil {
		t.Fatalf("Download() error = %v, want nil", err)
	}
	if got := downloadURL.Query().Get("version"); got != completedVersion {
		t.Fatalf("download version = %q, want pinned %q", got, completedVersion)
	}
	resp = fixture.request(t, http.MethodGet, downloadURL, "", nil)
	got, readErr := io.ReadAll(resp.Body)
	closeErr := resp.Body.Close()
	if readErr != nil || closeErr != nil {
		t.Fatalf("read/close GET response errors = %v/%v, want nil", readErr, closeErr)
	}
	if resp.StatusCode != http.StatusOK || string(got) != string(payload) {
		t.Fatalf("GET status/body = %d/%q, want %d/%q", resp.StatusCode, got, http.StatusOK, payload)
	}

	// The same signed PUT is rejected after its absolute expiry.
	advance(31 * time.Second)
	resp = fixture.request(t, http.MethodPut, upload.URL, mediaType, payload)
	resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("expired PUT status = %d, want %d", resp.StatusCode, http.StatusForbidden)
	}
	advance(30 * time.Second)
	resp = fixture.request(t, http.MethodGet, downloadURL, "", nil)
	resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("expired GET status = %d, want 403", resp.StatusCode)
	}
	if policy.calls != 3 {
		t.Fatalf("authorization calls = %d, want 3", policy.calls)
	}
}

type httpsObjectFixture struct {
	mu       sync.Mutex
	baseURL  *url.URL
	client   *http.Client
	now      func() time.Time
	staging  map[string][]byte
	versions map[string]map[string][]byte
	sequence int
}

var _ Signer = (*httpsObjectFixture)(nil)

func (f *httpsObjectFixture) SignUpload(_ context.Context, key string, size int64, mediaType string, expiresAt time.Time) (Upload, error) {
	u := f.capability("PUT", key, "", mediaType, size, expiresAt)
	return Upload{
		Method: http.MethodPut, URL: u, ExpiresAt: expiresAt,
		SignedHeaders: []string{"content-type", "content-length"},
		Header:        http.Header{"Content-Type": {mediaType}, "Content-Length": {strconv.FormatInt(size, 10)}},
	}, nil
}

func (f *httpsObjectFixture) VerifyUpload(_ context.Context, key string) (VerifiedUpload, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	version, ok := f.staging[key+"\x00version"]
	if !ok {
		return VerifiedUpload{}, ErrNotFound
	}
	return VerifiedUpload{Size: int64(len(f.staging[key])), MediaType: string(f.staging[key+"\x00type"]), Version: string(version)}, nil
}

func (f *httpsObjectFixture) DownloadURL(_ context.Context, key, version string, expiresAt time.Time) (*url.URL, error) {
	return f.capability("GET", key, version, "", 0, expiresAt), nil
}

func (f *httpsObjectFixture) DeleteStaging(_ context.Context, key string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.staging, key)
	delete(f.staging, key+"\x00type")
	delete(f.staging, key+"\x00version")
	delete(f.versions, key)
	return nil
}

func (f *httpsObjectFixture) capability(method, key, version, mediaType string, size int64, expiresAt time.Time) *url.URL {
	u := *f.baseURL
	u.Path = "/objects/" + url.PathEscape(key)
	q := u.Query()
	q.Set("method", method)
	q.Set("version", version)
	q.Set("type", mediaType)
	q.Set("length", strconv.FormatInt(size, 10))
	q.Set("expires", strconv.FormatInt(expiresAt.Unix(), 10))
	q.Set("signature", f.sign(method, key, version, mediaType, size, expiresAt.Unix()))
	u.RawQuery = q.Encode()
	return &u
}

func (f *httpsObjectFixture) sign(method, key, version, mediaType string, size, expiry int64) string {
	mac := hmac.New(sha256.New, []byte("fixture-only-signing-key"))
	fmt.Fprintf(mac, "%s\n%s\n%s\n%s\n%d\n%d", method, key, version, mediaType, size, expiry)
	return base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
}

func (f *httpsObjectFixture) serveHTTP(w http.ResponseWriter, r *http.Request) {
	key := strings.TrimPrefix(r.URL.Path, "/objects/")
	q := r.URL.Query()
	method, version, mediaType := q.Get("method"), q.Get("version"), q.Get("type")
	size, sizeErr := strconv.ParseInt(q.Get("length"), 10, 64)
	expiry, expiryErr := strconv.ParseInt(q.Get("expires"), 10, 64)
	if key == "" || sizeErr != nil || expiryErr != nil || method != r.Method ||
		!f.now().Before(time.Unix(expiry, 0)) ||
		!hmac.Equal([]byte(q.Get("signature")), []byte(f.sign(method, key, version, mediaType, size, expiry))) {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	if method == http.MethodPut {
		if r.Header.Get("Content-Type") != mediaType || r.ContentLength != size {
			http.Error(w, "forbidden", http.StatusForbidden)
			return
		}
		body, err := io.ReadAll(io.LimitReader(r.Body, size+1))
		if err != nil || int64(len(body)) != size {
			http.Error(w, "forbidden", http.StatusForbidden)
			return
		}
		f.mu.Lock()
		if _, exists := f.staging[key]; exists {
			f.mu.Unlock()
			http.Error(w, "already exists", http.StatusPreconditionFailed)
			return
		}
		f.staging[key] = append([]byte(nil), body...)
		f.staging[key+"\x00type"] = []byte(mediaType)
		f.sequence++
		storedVersion := fmt.Sprintf("version-%d", f.sequence)
		f.staging[key+"\x00version"] = []byte(storedVersion)
		if f.versions[key] == nil {
			f.versions[key] = make(map[string][]byte)
		}
		f.versions[key][storedVersion] = append([]byte(nil), body...)
		f.mu.Unlock()
		w.WriteHeader(http.StatusCreated)
		return
	}
	if method == http.MethodGet && version != "" {
		f.mu.Lock()
		body, ok := f.versions[key][version]
		body = append([]byte(nil), body...)
		f.mu.Unlock()
		if !ok {
			http.NotFound(w, r)
			return
		}
		_, _ = w.Write(body)
		return
	}
	http.Error(w, "forbidden", http.StatusForbidden)
}

func (f *httpsObjectFixture) overwrite(t *testing.T, key string, body []byte, mediaType string) {
	t.Helper()
	f.mu.Lock()
	defer f.mu.Unlock()
	f.sequence++
	version := fmt.Sprintf("version-%d", f.sequence)
	f.staging[key] = append([]byte(nil), body...)
	f.staging[key+"\x00type"] = []byte(mediaType)
	f.staging[key+"\x00version"] = []byte(version)
	f.versions[key][version] = append([]byte(nil), body...)
}

func (f *httpsObjectFixture) request(t *testing.T, method string, target *url.URL, mediaType string, body []byte) *http.Response {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), method, target.String(), bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	if mediaType != "" {
		req.Header.Set("Content-Type", mediaType)
	}
	resp, err := f.client.Do(req)
	if err != nil {
		t.Fatalf("HTTPS %s request failed", method)
	}
	return resp
}
