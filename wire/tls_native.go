//go:build !js || !wasm

package wire

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"fmt"
	"log/slog"
	"math/big"
	"net"
	"os"
	"sync"
	"time"
)

const (
	defaultCertPollInterval = time.Minute
	selfSignedValidity      = 24 * time.Hour
)

// certFiles serves a PEM certificate and key read from disk. It polls for
// content changes, so Kubernetes secret symlink swaps and certbot renewals are
// picked up. A broken reload keeps the last good pair.
type certFiles struct {
	certFile, keyFile string
	interval          time.Duration

	mu     sync.RWMutex
	cert   *tls.Certificate
	digest [sha256.Size]byte
	logger *slog.Logger
	err    error // initial load failure, reported by check

	// failed is the digest of the last content that did not parse, so a
	// persistent broken file is logged once. Only Run touches it.
	failed [sha256.Size]byte
	logged bool
}

// CertFiles loads certFile and keyFile. The initial load happens now and is
// validated by Serve. Serve runs the poller, which reloads when the file
// content changes. Each poll checks both files, so a symlink swap is applied
// as one unit. A reload that fails to parse keeps the last good pair and is
// logged through the server's logger.
func CertFiles(certFile, keyFile string) TLSSource {
	c := &certFiles{certFile: certFile, keyFile: keyFile, interval: defaultCertPollInterval}
	cert, digest, err := loadCertFiles(certFile, keyFile)
	c.cert, c.digest, c.err = cert, digest, err
	return c
}

func loadCertFiles(certFile, keyFile string) (*tls.Certificate, [sha256.Size]byte, error) {
	var zero [sha256.Size]byte
	certPEM, keyPEM, digest, err := readCertFiles(certFile, keyFile)
	if err != nil {
		return nil, zero, err
	}
	cert, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		return nil, zero, fmt.Errorf("wire: certificate pair: %w", err)
	}
	return &cert, digest, nil
}

// readCertFiles reads both files and digests them together.
func readCertFiles(certFile, keyFile string) (certPEM, keyPEM []byte, digest [sha256.Size]byte, err error) {
	certPEM, err = os.ReadFile(certFile)
	if err != nil {
		return nil, nil, digest, fmt.Errorf("wire: read certificate: %w", err)
	}
	keyPEM, err = os.ReadFile(keyFile)
	if err != nil {
		return nil, nil, digest, fmt.Errorf("wire: read key: %w", err)
	}
	h := sha256.New()
	fmt.Fprintf(h, "%d:", len(certPEM))
	h.Write(certPEM)
	fmt.Fprintf(h, "%d:", len(keyPEM))
	h.Write(keyPEM)
	copy(digest[:], h.Sum(nil))
	return certPEM, keyPEM, digest, nil
}

// GetCertificate returns the current certificate pair.
func (c *certFiles) GetCertificate(*tls.ClientHelloInfo) (*tls.Certificate, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if c.cert == nil {
		return nil, errors.New("wire: no certificate loaded")
	}
	return c.cert, nil
}

func (c *certFiles) check() error { return c.err }

func (c *certFiles) setLogger(l *slog.Logger) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.logger = l
}

// Run polls the files until ctx ends.
func (c *certFiles) Run(ctx context.Context) error {
	ticker := time.NewTicker(c.interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			c.reload()
		}
	}
}

// reload applies a changed, valid pair. Unchanged or broken content keeps the
// current pair.
func (c *certFiles) reload() {
	certPEM, keyPEM, digest, err := readCertFiles(c.certFile, c.keyFile)
	if err != nil {
		c.report(err, digest)
		return
	}
	c.mu.RLock()
	unchanged := digest == c.digest
	c.mu.RUnlock()
	if unchanged {
		return
	}
	cert, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		c.report(fmt.Errorf("wire: certificate pair: %w", err), digest)
		return
	}
	c.mu.Lock()
	c.cert, c.digest = &cert, digest
	logger := c.logger
	c.mu.Unlock()
	c.logged = false
	c.failed = [sha256.Size]byte{}
	if logger != nil {
		logger.Info("tls certificate reloaded", "cert_file", c.certFile)
	}
}

// report logs a failed reload once per distinct content digest.
func (c *certFiles) report(err error, digest [sha256.Size]byte) {
	if c.logged && digest == c.failed {
		return
	}
	c.logged = true
	c.failed = digest
	c.mu.RLock()
	logger := c.logger
	c.mu.RUnlock()
	if logger != nil {
		logger.Error("tls certificate reload failed; keeping last good certificate", "error", err)
	}
}

// selfSigned serves an in-memory certificate for tests and local use only.
type selfSigned struct {
	cert *tls.Certificate
	err  error
}

// SelfSigned creates an ECDSA P-256 certificate for hosts, valid for 24 hours
// and never renewed. Use it for tests and local development only: clients must
// trust it explicitly. Without hosts it covers localhost, 127.0.0.1 and ::1.
// Invalid input is reported by Serve.
func SelfSigned(hosts ...string) TLSSource {
	cert, err := newSelfSigned(hosts)
	return &selfSigned{cert: cert, err: err}
}

func newSelfSigned(hosts []string) (*tls.Certificate, error) {
	if len(hosts) == 0 {
		hosts = []string{"localhost", "127.0.0.1", "::1"}
	}
	template := x509.Certificate{
		Subject:     pkix.Name{CommonName: hosts[0]},
		NotBefore:   time.Now().Add(-time.Minute),
		NotAfter:    time.Now().Add(selfSignedValidity),
		KeyUsage:    x509.KeyUsageDigitalSignature,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	for _, host := range hosts {
		if host == "" {
			return nil, errors.New("wire: SelfSigned host must not be empty")
		}
		if ip := net.ParseIP(host); ip != nil {
			template.IPAddresses = append(template.IPAddresses, ip)
		} else {
			template.DNSNames = append(template.DNSNames, host)
		}
	}
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 127))
	if err != nil {
		return nil, fmt.Errorf("wire: serial number: %w", err)
	}
	template.SerialNumber = serial
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, fmt.Errorf("wire: generate key: %w", err)
	}
	der, err := x509.CreateCertificate(rand.Reader, &template, &template, key.Public(), key)
	if err != nil {
		return nil, fmt.Errorf("wire: create certificate: %w", err)
	}
	leaf, err := x509.ParseCertificate(der)
	if err != nil {
		return nil, fmt.Errorf("wire: parse certificate: %w", err)
	}
	return &tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key, Leaf: leaf}, nil
}

func (s *selfSigned) GetCertificate(*tls.ClientHelloInfo) (*tls.Certificate, error) {
	if s.err != nil {
		return nil, s.err
	}
	return s.cert, nil
}

func (s *selfSigned) check() error { return s.err }
