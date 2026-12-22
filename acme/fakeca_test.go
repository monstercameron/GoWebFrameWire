package acme

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"math/big"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

// fakeCA is a minimal in-process ACME directory. It accepts every JWS without
// checking signatures, validates challenges immediately and signs CSRs with a
// test root. It never contacts a real CA.
type fakeCA struct {
	t       *testing.T
	srv     *httptest.Server
	key     *ecdsa.PrivateKey
	root    *x509.Certificate
	rootPEM []byte

	mu        sync.Mutex
	nonce     int
	seq       int
	orders    map[string]*fakeOrder
	authzs    map[string]*fakeAuthz
	chalAuthz map[string]string
	certs     map[string][]byte
	finalized int
	dirHits   int
	failDir   bool
	orderHits int
}

type fakeOrder struct {
	domains   []string
	authz     []string
	finalized bool
	certID    string
}

type fakeAuthz struct {
	domain string
	valid  bool
	chal   string
}

type identifier struct {
	Type  string `json:"type"`
	Value string `json:"value"`
}

func newFakeCA(t *testing.T, tlsServer bool) *fakeCA {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	rootTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "fake acme root"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(24 * time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
	}
	der, err := x509.CreateCertificate(rand.Reader, rootTmpl, rootTmpl, key.Public(), key)
	if err != nil {
		t.Fatal(err)
	}
	root, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	f := &fakeCA{
		t: t, key: key, root: root,
		rootPEM: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
		orders:  map[string]*fakeOrder{}, authzs: map[string]*fakeAuthz{},
		chalAuthz: map[string]string{}, certs: map[string][]byte{},
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/dir", f.directory)
	mux.HandleFunc("/nonce", f.noncePage)
	mux.HandleFunc("/acct", f.newAccount)
	mux.HandleFunc("/new-order", f.newOrder)
	mux.HandleFunc("/order/", f.getOrder)
	mux.HandleFunc("/finalize/", f.finalize)
	mux.HandleFunc("/authz/", f.getAuthz)
	mux.HandleFunc("/chal/", f.challenge)
	mux.HandleFunc("/cert/", f.certificate)
	if tlsServer {
		f.srv = httptest.NewTLSServer(mux)
	} else {
		f.srv = httptest.NewServer(mux)
	}
	t.Cleanup(f.srv.Close)
	return f
}

func (f *fakeCA) url() string { return f.srv.URL }

func (f *fakeCA) counts() (dir, finalize int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.dirHits, f.finalized
}

func (f *fakeCA) reply(w http.ResponseWriter, status int, v any) {
	f.mu.Lock()
	f.nonce++
	nonce := fmt.Sprintf("nonce-%d", f.nonce)
	f.mu.Unlock()
	w.Header().Set("Replay-Nonce", nonce)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

// payload returns the decoded JWS payload, which is empty for POST-as-GET.
func payload(t *testing.T, r *http.Request) []byte {
	t.Helper()
	var j struct {
		Payload string `json:"payload"`
	}
	if err := json.NewDecoder(r.Body).Decode(&j); err != nil && err != io.EOF {
		t.Fatalf("decode JWS: %v", err)
	}
	p, err := base64.RawURLEncoding.DecodeString(j.Payload)
	if err != nil {
		t.Fatalf("decode JWS payload: %v", err)
	}
	return p
}

func (f *fakeCA) directory(w http.ResponseWriter, _ *http.Request) {
	f.mu.Lock()
	f.dirHits++
	fail := f.failDir
	f.mu.Unlock()
	if fail {
		http.Error(w, "unavailable", http.StatusServiceUnavailable)
		return
	}
	f.reply(w, http.StatusOK, map[string]string{
		"newNonce":   f.url() + "/nonce",
		"newAccount": f.url() + "/acct",
		"newOrder":   f.url() + "/new-order",
		"revokeCert": f.url() + "/revoke",
		"keyChange":  f.url() + "/key-change",
	})
}

func (f *fakeCA) noncePage(w http.ResponseWriter, _ *http.Request) {
	f.mu.Lock()
	f.nonce++
	nonce := fmt.Sprintf("nonce-%d", f.nonce)
	f.mu.Unlock()
	w.Header().Set("Replay-Nonce", nonce)
	w.WriteHeader(http.StatusOK)
}

func (f *fakeCA) newAccount(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Location", f.url()+"/acct/1")
	f.reply(w, http.StatusCreated, map[string]string{"status": "valid"})
}

func (f *fakeCA) newOrder(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Identifiers []identifier `json:"identifiers"`
	}
	if err := json.Unmarshal(payload(f.t, r), &req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	f.mu.Lock()
	f.seq++
	id := fmt.Sprint(f.seq)
	order := &fakeOrder{}
	var authzURLs []string
	for _, ident := range req.Identifiers {
		order.domains = append(order.domains, ident.Value)
		aid := fmt.Sprint("a", f.seq, "-", len(order.authz))
		order.authz = append(order.authz, aid)
		f.authzs[aid] = &fakeAuthz{domain: ident.Value, chal: "c" + aid}
		f.chalAuthz["c"+aid] = aid
		authzURLs = append(authzURLs, f.url()+"/authz/"+aid)
	}
	f.orders[id] = order
	f.mu.Unlock()
	w.Header().Set("Location", f.url()+"/order/"+id)
	f.reply(w, http.StatusCreated, f.orderJSON(id, "pending", authzURLs))
}

func (f *fakeCA) orderJSON(id, status string, authzURLs []string) map[string]any {
	f.mu.Lock()
	defer f.mu.Unlock()
	order := f.orders[id]
	if authzURLs == nil {
		for _, a := range order.authz {
			authzURLs = append(authzURLs, f.url()+"/authz/"+a)
		}
	}
	var ids []identifier
	for _, d := range order.domains {
		ids = append(ids, identifier{Type: "dns", Value: d})
	}
	out := map[string]any{
		"status":         status,
		"identifiers":    ids,
		"authorizations": authzURLs,
		"finalize":       f.url() + "/finalize/" + id,
	}
	if order.certID != "" {
		out["certificate"] = f.url() + "/cert/" + order.certID
	}
	return out
}

func (f *fakeCA) getOrder(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimPrefix(r.URL.Path, "/order/")
	f.mu.Lock()
	f.orderHits++
	order, ok := f.orders[id]
	f.mu.Unlock()
	if !ok {
		http.NotFound(w, r)
		return
	}
	status := "ready"
	if order.finalized {
		status = "valid"
	}
	f.reply(w, http.StatusOK, f.orderJSON(id, status, nil))
}

func (f *fakeCA) getAuthz(w http.ResponseWriter, r *http.Request) {
	aid := strings.TrimPrefix(r.URL.Path, "/authz/")
	f.mu.Lock()
	az, ok := f.authzs[aid]
	f.mu.Unlock()
	if !ok {
		http.NotFound(w, r)
		return
	}
	status := "pending"
	if az.valid {
		status = "valid"
	}
	challenges := []map[string]string{}
	for _, typ := range []string{"http-01", "tls-alpn-01"} {
		challenges = append(challenges, map[string]string{
			"type":   typ,
			"url":    f.url() + "/chal/" + az.chal + "/" + typ,
			"token":  "token-" + aid,
			"status": status,
		})
	}
	f.reply(w, http.StatusOK, map[string]any{
		"identifier": identifier{Type: "dns", Value: az.domain},
		"status":     status,
		"challenges": challenges,
	})
}

func (f *fakeCA) challenge(w http.ResponseWriter, r *http.Request) {
	name, _, _ := strings.Cut(strings.TrimPrefix(r.URL.Path, "/chal/"), "/")
	f.mu.Lock()
	aid := f.chalAuthz[name]
	if az, ok := f.authzs[aid]; ok {
		az.valid = true
	}
	f.mu.Unlock()
	f.reply(w, http.StatusOK, map[string]string{"type": "http-01", "url": r.URL.String(), "status": "valid"})
}

func (f *fakeCA) finalize(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimPrefix(r.URL.Path, "/finalize/")
	var req struct {
		CSR string `json:"csr"`
	}
	if err := json.Unmarshal(payload(f.t, r), &req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	csrDER, err := base64.RawURLEncoding.DecodeString(req.CSR)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	csr, err := x509.ParseCertificateRequest(csrDER)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	f.mu.Lock()
	order, ok := f.orders[id]
	if !ok {
		f.mu.Unlock()
		http.NotFound(w, r)
		return
	}
	f.finalized++
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(int64(f.finalized) + 100),
		Subject:      pkix.Name{CommonName: order.domains[0]},
		DNSNames:     csr.DNSNames,
		NotBefore:    time.Now().Add(-time.Minute),
		NotAfter:     time.Now().Add(90 * 24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, f.root, csr.PublicKey, f.key)
	if err != nil {
		f.mu.Unlock()
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	certPEM := append(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), f.rootPEM...)
	order.finalized = true
	order.certID = fmt.Sprint("c", id)
	f.certs[order.certID] = certPEM
	f.mu.Unlock()
	f.reply(w, http.StatusOK, f.orderJSON(id, "valid", nil))
}

func (f *fakeCA) certificate(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimPrefix(r.URL.Path, "/cert/")
	f.mu.Lock()
	data, ok := f.certs[id]
	f.mu.Unlock()
	if !ok {
		http.NotFound(w, r)
		return
	}
	w.Header().Set("Content-Type", "application/pem-certificate-chain")
	_, _ = w.Write(data)
}
