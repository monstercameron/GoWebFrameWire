package s3

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
)

func TestMinIOVersionPinnedUpload(t *testing.T) {
	binary := os.Getenv("WIRE_MINIO_BINARY")
	if binary == "" {
		t.Skip("WIRE_MINIO_BINARY is not set")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	root := t.TempDir()
	certFile, keyFile, roots := makeCertificate(t, root)
	certDir := filepath.Join(root, "certs")
	if err := os.MkdirAll(certDir, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(certFile, filepath.Join(certDir, "public.crt")); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(keyFile, filepath.Join(certDir, "private.key")); err != nil {
		t.Fatal(err)
	}
	port := freePort(t)
	address := net.JoinHostPort("127.0.0.1", port)
	const access, secret = "wire-admin", "wire-minio-secret-123"
	cmd := exec.CommandContext(ctx, binary, "server", filepath.Join(root, "data"), "--address", address, "--console-address", "127.0.0.1:0", "--certs-dir", certDir)
	cmd.Env = append(os.Environ(), "MINIO_ROOT_USER="+access, "MINIO_ROOT_PASSWORD="+secret, "MINIO_UPDATE=off")
	serverOutput := &lockedBuffer{}
	cmd.Stdout, cmd.Stderr = serverOutput, serverOutput
	if err := cmd.Start(); err != nil {
		t.Fatalf("start MinIO: %v", err)
	}
	t.Cleanup(func() {
		if cmd.Process != nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
	})
	endpoint := "https://" + address
	transport := &http.Transport{TLSClientConfig: &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12}, ForceAttemptHTTP2: false}
	client, err := minio.New(address, &minio.Options{Creds: credentialsForTest(access, secret), Secure: true, Transport: transport})
	if err != nil {
		t.Fatal(err)
	}
	readyClient := &http.Client{Transport: transport, Timeout: 10 * time.Second}
	for {
		request, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint+"/minio/health/ready", nil)
		if err == nil {
			response, requestErr := readyClient.Do(request)
			if requestErr == nil {
				response.Body.Close()
				if response.StatusCode == http.StatusOK && strings.Contains(serverOutput.String(), "MinIO Object Storage Server") {
					break
				}
			}
		}
		select {
		case <-ctx.Done():
			t.Fatalf("MinIO did not become ready: %v", ctx.Err())
		case <-time.After(100 * time.Millisecond):
		}
	}
	const bucket = "wire-integration"
	if err := client.MakeBucket(ctx, bucket, minio.MakeBucketOptions{Region: "us-east-1"}); err != nil {
		t.Fatal(err)
	}
	if err := client.EnableVersioning(ctx, bucket); err != nil {
		t.Fatal(err)
	}
	if _, err := client.PutObject(ctx, bucket, "readiness/probe", strings.NewReader("ready"), 5, minio.PutObjectOptions{ContentType: "text/plain"}); err != nil {
		t.Fatalf("warm S3 data plane: %v", err)
	}
	signer, err := New(ctx, Config{Endpoint: endpoint, Bucket: bucket, AccessKey: access, SecretKey: secret, Transport: transport})
	if err != nil {
		t.Fatal(err)
	}
	// MinIO closes a connection after refusing an upload, and net/http does not
	// retry a PUT sent on it, so give every request its own connection.
	dataTransport := &http.Transport{TLSClientConfig: &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12}, ForceAttemptHTTP2: false, DisableKeepAlives: true}
	dataClient := &http.Client{Transport: dataTransport, Timeout: 10 * time.Second}
	payload, mediaType := []byte("version-one-body"), "text/plain"
	upload, err := signer.SignUpload(ctx, "stage/item", int64(len(payload)), mediaType, time.Now().Add(2*time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	put := func(target *url.URL, body []byte, contentType string) *http.Response {
		t.Helper()
		req, err := http.NewRequestWithContext(ctx, http.MethodPut, target.String(), strings.NewReader(string(body)))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Content-Type", contentType)
		req.Header.Set("If-None-Match", "*")
		resp, err := dataClient.Do(req)
		if err != nil {
			t.Fatalf("signed PUT request failed: %v; MinIO log: %s", errors.Unwrap(err), serverOutput.String()) // the full error holds the signed URL
		}
		return resp
	}
	resp := put(upload.URL, payload, mediaType)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusCreated {
		t.Fatalf("signed PUT status = %d", resp.StatusCode)
	}
	repeated := put(upload.URL, payload, mediaType)
	repeated.Body.Close()
	if repeated.StatusCode != http.StatusPreconditionFailed {
		t.Fatalf("repeated create-only PUT status = %d, want %d", repeated.StatusCode, http.StatusPreconditionFailed)
	}
	wrongTypeUpload, err := signer.SignUpload(ctx, "stage/wrong-type", int64(len(payload)), mediaType, time.Now().Add(2*time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	badType := put(wrongTypeUpload.URL, payload, "application/json")
	badType.Body.Close()
	if badType.StatusCode < 400 {
		t.Fatalf("wrong signed type status = %d, want rejection", badType.StatusCode)
	}
	wrongLengthUpload, err := signer.SignUpload(ctx, "stage/wrong-length", int64(len(payload)), mediaType, time.Now().Add(2*time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	wrongLength := put(wrongLengthUpload.URL, append(append([]byte(nil), payload...), '!'), mediaType)
	wrongLength.Body.Close()
	if wrongLength.StatusCode < 400 {
		t.Fatalf("wrong signed length status = %d, want rejection", wrongLength.StatusCode)
	}
	verified, err := signer.VerifyUpload(ctx, "stage/item")
	if err != nil {
		t.Fatal(err)
	}
	if verified.Size != int64(len(payload)) || verified.MediaType != mediaType || verified.Version == "" {
		t.Fatalf("verified upload = %+v", verified)
	}
	if _, err := client.PutObject(ctx, bucket, "stage/item", strings.NewReader("replacement"), int64(len("replacement")), minio.PutObjectOptions{ContentType: mediaType}); err != nil {
		t.Fatal(err)
	}
	downloadURL, err := signer.DownloadURL(ctx, "stage/item", verified.Version, time.Now().Add(time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	gotURL, err := url.Parse(downloadURL.String())
	if err != nil || gotURL.Query().Get("versionId") != verified.Version {
		t.Fatalf("download URL version = %q, want %q (parse error %v)", gotURL.Query().Get("versionId"), verified.Version, err)
	}
	get, err := http.NewRequestWithContext(ctx, http.MethodGet, downloadURL.String(), nil)
	if err != nil {
		t.Fatal(err)
	}
	response, err := dataClient.Do(get)
	if err != nil {
		t.Fatal(err)
	}
	body, readErr := io.ReadAll(response.Body)
	response.Body.Close()
	if readErr != nil || response.StatusCode != http.StatusOK || string(body) != string(payload) {
		t.Fatalf("versioned GET status/body/error = %d/%q/%v", response.StatusCode, body, readErr)
	}
	if err := signer.DeleteStaging(ctx, "readiness/probe"); err != nil {
		t.Fatalf("DeleteStaging() error = %v", err)
	}
	if err := signer.DeleteStaging(ctx, "readiness/probe"); err != nil {
		t.Fatalf("repeated DeleteStaging() error = %v", err)
	}
	if err := client.SuspendVersioning(ctx, bucket); err != nil {
		t.Fatal(err)
	}
	if _, err := New(ctx, Config{Endpoint: endpoint, Bucket: bucket, AccessKey: access, SecretKey: secret, Transport: transport}); err == nil {
		t.Fatal("New() accepted a bucket without versioning")
	}
}

type lockedBuffer struct {
	mu     sync.Mutex
	buffer bytes.Buffer
}

func (b *lockedBuffer) Write(data []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buffer.Write(data)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buffer.String()
}

func makeCertificate(t *testing.T, dir string) (string, string, *x509.CertPool) {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "127.0.0.1"}, NotBefore: time.Now().Add(-time.Minute), NotAfter: time.Now().Add(time.Hour), DNSNames: []string{"localhost"}, IPAddresses: []net.IP{net.ParseIP("127.0.0.1")}, KeyUsage: x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER})
	certPath, keyPath := filepath.Join(dir, "public.crt"), filepath.Join(dir, "private.key")
	if err := os.WriteFile(certPath, certPEM, 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyPath, keyPEM, 0600); err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(certPEM) {
		t.Fatal("failed to load test certificate")
	}
	return certPath, keyPath, roots
}

func freePort(t *testing.T) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	_, port, err := net.SplitHostPort(listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	return port
}

func credentialsForTest(access, secret string) *credentials.Credentials {
	return credentials.NewStaticV4(access, secret, "")
}
