//go:build !js || !wasm

package wire

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"log/slog"
	"math/big"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// writePair writes a PEM certificate and key for a fresh ECDSA key and returns
// the serial number it used.
func writePair(t *testing.T, certPath, keyPath string) *big.Int {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	serial, err := rand.Int(rand.Reader, big.NewInt(1<<40))
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: serial,
		Subject:      pkix.Name{CommonName: "reload"},
		NotBefore:    time.Now().Add(-time.Minute),
		NotAfter:     time.Now().Add(time.Hour),
		DNSNames:     []string{"localhost"},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, key.Public(), key)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	writeFile(t, certPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}))
	writeFile(t, keyPath, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}))
	return serial
}

func writeFile(t *testing.T, path string, data []byte) {
	t.Helper()
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
}

func mustRead(t *testing.T, path string) []byte {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func servedSerial(t *testing.T, src TLSSource) string {
	t.Helper()
	cert, err := src.GetCertificate(&tls.ClientHelloInfo{})
	if err != nil {
		t.Fatal(err)
	}
	return cert.Leaf.SerialNumber.String()
}

func TestCertFilesReloadsValidChangesAndKeepsLastGoodPair(t *testing.T) {
	dir := t.TempDir()
	certPath, keyPath := filepath.Join(dir, "cert.pem"), filepath.Join(dir, "key.pem")
	first := writePair(t, certPath, keyPath)
	src := CertFiles(certPath, keyPath)
	cf := src.(*certFiles)
	var logs bytes.Buffer
	cf.setLogger(slog.New(slog.NewTextHandler(&logs, nil)))
	if got := servedSerial(t, src); got != first.String() {
		t.Fatalf("initial serial = %s, want %s", got, first)
	}

	second := writePair(t, certPath, keyPath)
	cf.reload()
	if got := servedSerial(t, src); got != second.String() {
		t.Fatalf("after valid change serial = %s, want %s", got, second)
	}
	if !strings.Contains(logs.String(), "tls certificate reloaded") {
		t.Fatalf("log = %q, want reload record", logs.String())
	}

	writeFile(t, certPath, []byte("not a certificate"))
	cf.reload()
	cf.reload()
	if got := servedSerial(t, src); got != second.String() {
		t.Fatalf("broken reload changed serial to %s, want last good %s", got, second)
	}
	if n := strings.Count(logs.String(), "keeping last good certificate"); n != 1 {
		t.Fatalf("broken reload logged %d times, want once: %q", n, logs.String())
	}

	// A certificate paired with a key from another pair must not replace the
	// last good pair, even though both files parse on their own.
	writePair(t, certPath, keyPath)
	other := t.TempDir()
	_ = writePair(t, filepath.Join(other, "c.pem"), filepath.Join(other, "k.pem"))
	writeFile(t, keyPath, mustRead(t, filepath.Join(other, "k.pem")))
	cf.reload()
	if got := servedSerial(t, src); got != second.String() {
		t.Fatalf("mismatched pair replaced serial %s; want last good %s", got, second)
	}
}

func TestCertFilesFollowsKubernetesStyleSymlinkSwap(t *testing.T) {
	root := t.TempDir()
	for _, v := range []string{"v1", "v2"} {
		if err := os.Mkdir(filepath.Join(root, v), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	serials := map[string]*big.Int{}
	serials["v1"] = writePair(t, filepath.Join(root, "v1", "cert.pem"), filepath.Join(root, "v1", "key.pem"))
	serials["v2"] = writePair(t, filepath.Join(root, "v2", "cert.pem"), filepath.Join(root, "v2", "key.pem"))
	current := filepath.Join(root, "current")
	if err := os.Symlink("v1", current); err != nil {
		t.Fatal(err)
	}
	certPath, keyPath := filepath.Join(current, "cert.pem"), filepath.Join(current, "key.pem")
	src := CertFiles(certPath, keyPath)
	if got := servedSerial(t, src); got != serials["v1"].String() {
		t.Fatalf("initial serial via symlink = %s, want v1", got)
	}

	// Swap the link atomically, the way the kubelet publishes new secrets.
	tmp := filepath.Join(root, "current.tmp")
	if err := os.Symlink("v2", tmp); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(tmp, current); err != nil {
		t.Fatal(err)
	}
	src.(*certFiles).reload()
	if got := servedSerial(t, src); got != serials["v2"].String() {
		t.Fatalf("after symlink swap serial = %s, want v2", got)
	}
}

func TestCertFilesRunPollsUntilContextEnds(t *testing.T) {
	dir := t.TempDir()
	certPath, keyPath := filepath.Join(dir, "cert.pem"), filepath.Join(dir, "key.pem")
	first := writePair(t, certPath, keyPath)
	src := CertFiles(certPath, keyPath)
	cf := src.(*certFiles)
	cf.interval = 5 * time.Millisecond

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- cf.Run(ctx) }()
	second := writePair(t, certPath, keyPath)

	deadline := time.Now().Add(5 * time.Second)
	for servedSerial(t, src) != second.String() {
		if time.Now().After(deadline) {
			t.Fatalf("poller did not pick up serial %s; still %s (first %s)", second, servedSerial(t, src), first)
		}
		time.Sleep(5 * time.Millisecond)
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Run error = %v, want nil", err)
	}
}

func TestCertFilesInitialLoadFailureIsReportedByCheck(t *testing.T) {
	dir := t.TempDir()
	src := CertFiles(filepath.Join(dir, "missing.pem"), filepath.Join(dir, "missing.key"))
	if err := src.(interface{ check() error }).check(); err == nil {
		t.Fatal("check() = nil, want missing file error")
	}
	if _, err := src.GetCertificate(&tls.ClientHelloInfo{}); err == nil {
		t.Fatal("GetCertificate succeeded without a loaded pair")
	}
}

func TestServeHTTPServerDefaultsAreBounded(t *testing.T) {
	srv := newHTTPServer(nil, 0)
	if srv.ReadHeaderTimeout != 10*time.Second || srv.ReadTimeout != 60*time.Second || srv.IdleTimeout != 90*time.Second {
		t.Fatalf("timeouts = header %v read %v idle %v, want 10s 60s 90s", srv.ReadHeaderTimeout, srv.ReadTimeout, srv.IdleTimeout)
	}
	if srv.MaxHeaderBytes != 1<<20 {
		t.Fatalf("MaxHeaderBytes = %d, want 1 MiB", srv.MaxHeaderBytes)
	}
	if srv.WriteTimeout != 0 {
		t.Fatalf("WriteTimeout = %v, want 0 so streams are not cut", srv.WriteTimeout)
	}
}
