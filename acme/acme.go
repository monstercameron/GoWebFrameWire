// Package acme obtains and renews TLS certificates from an ACME CA such as
// Let's Encrypt, using x/crypto's autocert. It does not import Wire. Its
// GetCertificate, NextProtos, HTTPHandler and Run methods match the optional
// methods that wire.Serve detects on a TLS source.
package acme

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	"golang.org/x/crypto/acme"
	"golang.org/x/crypto/acme/autocert"
)

const (
	defaultCheckInterval = 12 * time.Hour
	defaultMaxBackoff    = 5 * time.Minute
	initialBackoff       = time.Second

	// maxClientRetries bounds the retries that autocert's ACME client makes
	// inside one GetCertificate call. That client sleeps on a background
	// context, so its sleeps are kept short to let Run stop promptly.
	maxClientRetries  = 4
	clientRetryBase   = 100 * time.Millisecond
	clientRetryMaxGap = time.Second
)

// Config selects the names to certify and where state is kept. Domains is an
// allowlist: no certificate is requested for any other name.
type Config struct {
	// Domains lists the names to certify. Required.
	Domains []string
	// Email is the contact address sent to the CA. Optional.
	Email string
	// CacheDir persists account keys and certificates across restarts. Required,
	// because re-requesting certificates on every start risks CA rate limits.
	CacheDir string
	// DirectoryURL is the ACME directory. Empty means Let's Encrypt production.
	DirectoryURL string
	// CAFile is a PEM root bundle for a private directory, such as Pebble or
	// step-ca. Empty uses the system roots.
	CAFile string
	// CheckInterval is how often Run re-checks each name, which renews the
	// certificate before expiry. Zero means 12 hours.
	CheckInterval time.Duration
	// MaxBackoff bounds the retry delay after a failed request. Zero means 5
	// minutes. Retries start at one second and double up to this bound.
	MaxBackoff time.Duration
	// Logger receives request failures from Run. Nil uses slog.Default.
	Logger *slog.Logger
}

// Manager owns the autocert state for one set of names. Create it with New.
// Its methods are safe for concurrent use.
type Manager struct {
	auto     *autocert.Manager
	domains  []string
	interval time.Duration
	backoff  time.Duration
	logger   *slog.Logger

	mu      sync.Mutex
	stopped <-chan struct{} // closed when the Run context ends
}

// New validates cfg and returns a Manager. It contacts no CA. Accepting the
// CA's terms of service is automatic, so set Config only after reviewing them.
func New(cfg Config) (*Manager, error) {
	if len(cfg.Domains) == 0 {
		return nil, errors.New("acme: at least one domain is required")
	}
	domains := make([]string, 0, len(cfg.Domains))
	for _, d := range cfg.Domains {
		if d == "" || strings.ContainsAny(d, " /\\:@") {
			return nil, fmt.Errorf("acme: invalid domain %q", d)
		}
		domains = append(domains, d)
	}
	if cfg.CacheDir == "" {
		return nil, errors.New("acme: CacheDir is required")
	}
	if cfg.CheckInterval < 0 || cfg.MaxBackoff < 0 {
		return nil, errors.New("acme: intervals must not be negative")
	}
	m := &Manager{
		domains:  domains,
		interval: cfg.CheckInterval,
		backoff:  cfg.MaxBackoff,
		logger:   cfg.Logger,
	}
	m.auto = &autocert.Manager{
		Prompt:     autocert.AcceptTOS,
		Cache:      autocert.DirCache(cfg.CacheDir),
		HostPolicy: autocert.HostWhitelist(domains...),
		Email:      cfg.Email,
	}
	client := &acme.Client{DirectoryURL: cfg.DirectoryURL, RetryBackoff: m.clientBackoff}
	if cfg.CAFile != "" {
		pool, err := loadRoots(cfg.CAFile)
		if err != nil {
			return nil, err
		}
		client.HTTPClient = &http.Client{
			Timeout:   time.Minute,
			Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}},
		}
	}
	m.auto.Client = client
	if m.interval == 0 {
		m.interval = defaultCheckInterval
	}
	if m.backoff == 0 {
		m.backoff = defaultMaxBackoff
	}
	if m.logger == nil {
		m.logger = slog.Default()
	}
	return m, nil
}

// clientBackoff sets the delay before autocert's ACME client retries a
// transient CA error. It returns zero, which ends the retries, after a bounded
// number of attempts or once Run has been canceled.
func (m *Manager) clientBackoff(n int, _ *http.Request, _ *http.Response) time.Duration {
	m.mu.Lock()
	stopped := m.stopped
	m.mu.Unlock()
	if stopped != nil {
		select {
		case <-stopped:
			return 0
		default:
		}
	}
	if n > maxClientRetries {
		return 0
	}
	return min(clientRetryBase<<(n-1), clientRetryMaxGap)
}

func loadRoots(path string) (*x509.CertPool, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("acme: read CA file: %w", err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(data) {
		return nil, fmt.Errorf("acme: CA file %s holds no PEM certificates", path)
	}
	return pool, nil
}

// GetCertificate returns the certificate for the requested name. Names outside
// Domains are refused. A missing certificate is requested from the CA during
// the handshake. Use it as the TLS source's GetCertificate.
func (m *Manager) GetCertificate(hello *tls.ClientHelloInfo) (*tls.Certificate, error) {
	return m.auto.GetCertificate(hello)
}

// NextProtos returns the ALPN protocol for TLS-ALPN-01 challenges. Wire adds
// it to the TCP listener only, never to HTTP/3.
func (m *Manager) NextProtos() []string {
	return []string{acme.ALPNProto}
}

// HTTPHandler answers HTTP-01 challenges under /.well-known/acme-challenge/ and
// passes every other request to fallback. Wire places it in front of the HTTPS
// redirect and always routes probe paths around it.
func (m *Manager) HTTPHandler(fallback http.Handler) http.Handler {
	return m.auto.HTTPHandler(fallback)
}

// Run requests every configured name at start and then re-checks it every
// CheckInterval, which renews certificates before they expire. A failed request
// is logged and retried with exponential backoff, bounded by MaxBackoff. Run
// returns nil after ctx ends and every name's loop has stopped. Run may take up
// to about a second longer than ctx to return, because autocert's ACME client
// finishes its current short retry sleep.
func (m *Manager) Run(ctx context.Context) error {
	m.mu.Lock()
	m.stopped = ctx.Done()
	m.mu.Unlock()
	var wg sync.WaitGroup
	for _, domain := range m.domains {
		wg.Add(1)
		go func() {
			defer wg.Done()
			m.keep(ctx, domain)
		}()
	}
	wg.Wait()
	return nil
}

func (m *Manager) keep(ctx context.Context, domain string) {
	start := min(initialBackoff, m.backoff)
	delay := start
	for {
		wait := m.interval
		_, err := m.auto.GetCertificate(&tls.ClientHelloInfo{ServerName: domain})
		if err == nil {
			delay = start
		} else {
			wait = delay
			m.logger.Warn("acme certificate request failed", "domain", domain, "retry_in", wait, "error", err)
			delay = min(delay*2, m.backoff)
		}
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}
