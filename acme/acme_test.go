package acme

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func baseConfig(t *testing.T, ca *fakeCA, domains ...string) Config {
	t.Helper()
	return Config{
		Domains:       domains,
		Email:         "ops@example.test",
		CacheDir:      t.TempDir(),
		DirectoryURL:  ca.url() + "/dir",
		CheckInterval: time.Hour,
		MaxBackoff:    20 * time.Millisecond,
		Logger:        slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
}

func TestNewRejectsInvalidConfigWithoutContactingCA(t *testing.T) {
	ca := newFakeCA(t, false)
	badCA := filepath.Join(t.TempDir(), "bad.pem")
	if err := os.WriteFile(badCA, []byte("not pem"), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name   string
		mutate func(*Config)
	}{
		{name: "no domains", mutate: func(c *Config) { c.Domains = nil }},
		{name: "empty domain", mutate: func(c *Config) { c.Domains = []string{""} }},
		{name: "domain with space", mutate: func(c *Config) { c.Domains = []string{"a b.example.test"} }},
		{name: "domain with URL syntax", mutate: func(c *Config) { c.Domains = []string{"https://example.test"} }},
		{name: "missing cache dir", mutate: func(c *Config) { c.CacheDir = "" }},
		{name: "negative check interval", mutate: func(c *Config) { c.CheckInterval = -time.Second }},
		{name: "negative max backoff", mutate: func(c *Config) { c.MaxBackoff = -time.Second }},
		{name: "CA file without certificates", mutate: func(c *Config) { c.CAFile = badCA }},
		{name: "CA file missing", mutate: func(c *Config) { c.CAFile = filepath.Join(t.TempDir(), "none.pem") }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := baseConfig(t, ca, "app.example.test")
			tc.mutate(&cfg)
			if _, err := New(cfg); err == nil {
				t.Fatal("New error = nil, want validation error")
			}
		})
	}
	if dir, finalize := ca.counts(); dir != 0 || finalize != 0 {
		t.Fatalf("validation contacted the CA: directory=%d finalize=%d", dir, finalize)
	}
}

func TestGetCertificateRefusesNamesOutsideAllowlist(t *testing.T) {
	ca := newFakeCA(t, false)
	m, err := New(baseConfig(t, ca, "app.example.test"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := m.GetCertificate(&tls.ClientHelloInfo{ServerName: "evil.example.test"}); err == nil {
		t.Fatal("GetCertificate for a name outside Domains succeeded")
	}
	if dir, _ := ca.counts(); dir != 0 {
		t.Fatalf("refused name still contacted the directory %d times", dir)
	}
}

func TestNextProtosAdvertisesOnlyTLSALPNChallenge(t *testing.T) {
	m, err := New(Config{Domains: []string{"app.example.test"}, CacheDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	if got := m.NextProtos(); len(got) != 1 || got[0] != "acme-tls/1" {
		t.Fatalf("NextProtos = %v, want [acme-tls/1]", got)
	}
}

func TestHTTPHandlerAnswersChallengesBeforeFallback(t *testing.T) {
	m, err := New(Config{Domains: []string{"app.example.test"}, CacheDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	h := m.HTTPHandler(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, "fallback")
	}))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/.well-known/acme-challenge/unknown-token", nil))
	if rec.Body.String() == "fallback" {
		t.Fatal("unknown challenge reached the fallback, want the ACME handler to answer")
	}
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/page", nil))
	if rec.Body.String() != "fallback" {
		t.Fatalf("non-challenge body = %q, want fallback", rec.Body.String())
	}
}

func TestRunObtainsCertificateFromFakeDirectory(t *testing.T) {
	ca := newFakeCA(t, true)
	cfg := baseConfig(t, ca, "app.example.test", "www.example.test")
	// Trust the fake directory's TLS certificate through CAFile.
	caFile := filepath.Join(t.TempDir(), "dir-ca.pem")
	leaf := ca.srv.Certificate()
	if err := os.WriteFile(caFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: leaf.Raw}), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg.CAFile = caFile
	cfg.DirectoryURL = ca.url() + "/dir"
	m, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- m.Run(ctx) }()
	deadline := time.Now().Add(20 * time.Second)
	for {
		if _, finalize := ca.counts(); finalize >= 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("issuance did not finish")
		}
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Run error = %v, want nil", err)
	}

	cert, err := m.GetCertificate(&tls.ClientHelloInfo{ServerName: "www.example.test"})
	if err != nil {
		t.Fatalf("GetCertificate after issuance: %v", err)
	}
	parsed, err := x509.ParseCertificate(cert.Certificate[0])
	if err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	roots.AddCert(ca.root)
	if _, err := parsed.Verify(x509.VerifyOptions{DNSName: "www.example.test", Roots: roots}); err != nil {
		t.Fatalf("issued certificate does not verify for www.example.test: %v", err)
	}
}

func TestRunRetriesFailuresWithBoundedBackoffAndLogs(t *testing.T) {
	ca := newFakeCA(t, false)
	ca.mu.Lock()
	ca.failDir = true
	ca.mu.Unlock()
	var logs bytes.Buffer
	var mu sync.Mutex
	cfg := baseConfig(t, ca, "app.example.test")
	cfg.Logger = slog.New(slog.NewTextHandler(&lockedWriter{mu: &mu, w: &logs}, nil))
	m, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- m.Run(ctx) }()

	deadline := time.Now().Add(20 * time.Second)
	for {
		if dir, _ := ca.counts(); dir >= 4 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("Run did not retry: directory hits = %d", func() int { d, _ := ca.counts(); return d }())
		}
		time.Sleep(5 * time.Millisecond)
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run error = %v, want nil", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not return promptly after cancellation")
	}
	mu.Lock()
	defer mu.Unlock()
	got := logs.String()
	if !strings.Contains(got, "acme certificate request failed") || !strings.Contains(got, "app.example.test") {
		t.Fatalf("failures not logged: %q", got)
	}
	if !strings.Contains(got, "retry_in=20ms") {
		t.Fatalf("retry delay not bounded by MaxBackoff: %q", got)
	}
}

// lockedWriter serializes log writes from Run's goroutines.
type lockedWriter struct {
	mu *sync.Mutex
	w  *bytes.Buffer
}

func (l *lockedWriter) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.w.Write(p)
}
