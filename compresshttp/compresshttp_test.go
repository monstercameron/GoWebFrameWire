//go:build !js || !wasm

package compresshttp

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"strings"
	"testing"
	"testing/fstest"
	"time"
)

func TestFileNegotiationAndVary(t *testing.T) {
	fsys := fstest.MapFS{
		"asset.js":     {Data: []byte("identity")},
		"asset.js.gz":  {Data: []byte("gzip-bytes")},
		"asset.js.br":  {Data: []byte("brotli-bytes")},
		"asset.js.zst": {Data: []byte("zstd-bytes")},
	}
	tests := []struct {
		name, accept, wantEncoding, wantBody string
	}{
		{name: "identity by default", wantBody: "identity"},
		{name: "quality selects gzip", accept: "br;q=0.2, gzip;q=0.8, identity;q=0.1", wantEncoding: "gzip", wantBody: "gzip-bytes"},
		{name: "server tie order", accept: "br, zstd, gzip", wantEncoding: "zstd", wantBody: "zstd-bytes"},
		{name: "identity wins on higher quality", accept: "gzip;q=0.5, identity;q=0.8", wantBody: "identity"},
		{name: "zero wildcard forbids identity", accept: "*;q=0, br;q=0.7", wantEncoding: "br", wantBody: "brotli-bytes"},
		{name: "explicit zero overrides wildcard", accept: "*;q=1, gzip;q=0, identity;q=0", wantEncoding: "zstd", wantBody: "zstd-bytes"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, "/asset.js", nil)
			if tc.accept != "" {
				req.Header.Set("Accept-Encoding", tc.accept)
			}
			rec := httptest.NewRecorder()
			File(fsys, "asset.js").ServeHTTP(rec, req)
			if rec.Code != http.StatusOK {
				t.Fatalf("status got %d, want %d", rec.Code, http.StatusOK)
			}
			if got := rec.Header().Get("Content-Encoding"); got != tc.wantEncoding {
				t.Errorf("Content-Encoding got %q, want %q", got, tc.wantEncoding)
			}
			if got := rec.Body.String(); got != tc.wantBody {
				t.Errorf("body got %q, want %q", got, tc.wantBody)
			}
			if !hasVary(rec.Header(), "Accept-Encoding") {
				t.Errorf("Vary got %q, want Accept-Encoding", rec.Header().Values("Vary"))
			}
		})
	}
}

func TestFileValidatorsHeadAndRangesUseSelectedBytes(t *testing.T) {
	mod := time.Date(2026, time.December, 20, 12, 0, 0, 0, time.UTC)
	fsys := fstest.MapFS{
		"asset.bin":    {Data: []byte("identity-content"), ModTime: mod},
		"asset.bin.gz": {Data: []byte("0123456789"), ModTime: mod},
	}
	handler := File(fsys, "asset.bin")

	get := httptest.NewRequest(http.MethodGet, "/asset.bin", nil)
	get.Header.Set("Accept-Encoding", "gzip")
	full := httptest.NewRecorder()
	handler.ServeHTTP(full, get)
	if full.Code != http.StatusOK || full.Body.String() != "0123456789" || full.Header().Get("Content-Length") != "10" {
		t.Fatalf("gzip response got status=%d body=%q length=%q", full.Code, full.Body.String(), full.Header().Get("Content-Length"))
	}
	etag := full.Header().Get("ETag")
	if etag == "" {
		t.Fatal("selected representation has no ETag")
	}

	head := httptest.NewRequest(http.MethodHead, "/asset.bin", nil)
	head.Header.Set("Accept-Encoding", "gzip")
	headRec := httptest.NewRecorder()
	handler.ServeHTTP(headRec, head)
	if headRec.Code != http.StatusOK || headRec.Body.Len() != 0 || headRec.Header().Get("Content-Length") != "10" {
		t.Errorf("HEAD got status=%d body=%q length=%q", headRec.Code, headRec.Body.String(), headRec.Header().Get("Content-Length"))
	}

	ranged := httptest.NewRequest(http.MethodGet, "/asset.bin", nil)
	ranged.Header.Set("Accept-Encoding", "gzip")
	ranged.Header.Set("Range", "bytes=2-4")
	rangeRec := httptest.NewRecorder()
	handler.ServeHTTP(rangeRec, ranged)
	if rangeRec.Code != http.StatusPartialContent || rangeRec.Body.String() != "234" || rangeRec.Header().Get("Content-Range") != "bytes 2-4/10" || rangeRec.Header().Get("Content-Length") != "3" {
		t.Errorf("range got status=%d body=%q Content-Range=%q Content-Length=%q", rangeRec.Code, rangeRec.Body.String(), rangeRec.Header().Get("Content-Range"), rangeRec.Header().Get("Content-Length"))
	}

	conditional := httptest.NewRequest(http.MethodGet, "/asset.bin", nil)
	conditional.Header.Set("Accept-Encoding", "gzip")
	conditional.Header.Set("If-None-Match", etag)
	conditional.Header.Set("If-Modified-Since", mod.Add(time.Hour).Format(http.TimeFormat))
	conditionalRec := httptest.NewRecorder()
	handler.ServeHTTP(conditionalRec, conditional)
	if conditionalRec.Code != http.StatusNotModified {
		t.Errorf("If-None-Match got status %d, want %d", conditionalRec.Code, http.StatusNotModified)
	}

	staleValidator := httptest.NewRequest(http.MethodGet, "/asset.bin", nil)
	staleValidator.Header.Set("If-None-Match", `"old"`)
	staleValidator.Header.Set("If-Modified-Since", mod.Add(time.Hour).Format(http.TimeFormat))
	staleValidatorRec := httptest.NewRecorder()
	handler.ServeHTTP(staleValidatorRec, staleValidator)
	if staleValidatorRec.Code != http.StatusOK {
		t.Errorf("unmatched If-None-Match did not take precedence over date: got %d, want %d", staleValidatorRec.Code, http.StatusOK)
	}

	failedMatch := httptest.NewRequest(http.MethodGet, "/asset.bin", nil)
	failedMatch.Header.Set("If-Match", `"old"`)
	failedMatchRec := httptest.NewRecorder()
	handler.ServeHTTP(failedMatchRec, failedMatch)
	if failedMatchRec.Code != http.StatusPreconditionFailed {
		t.Errorf("stale If-Match got %d, want %d", failedMatchRec.Code, http.StatusPreconditionFailed)
	}

	identity := httptest.NewRequest(http.MethodGet, "/asset.bin", nil)
	identity.Header.Set("If-None-Match", etag)
	identityRec := httptest.NewRecorder()
	handler.ServeHTTP(identityRec, identity)
	if identityRec.Code != http.StatusOK {
		t.Errorf("variant ETag matched identity: status got %d, want %d", identityRec.Code, http.StatusOK)
	}
}

func TestFileNotAcceptableAndNoTransform(t *testing.T) {
	fsys := fstest.MapFS{
		"asset":    {Data: []byte("plain")},
		"asset.gz": {Data: []byte("zip")},
	}
	h := File(fsys, "asset")

	denied := httptest.NewRequest(http.MethodGet, "/asset", nil)
	denied.Header.Set("Accept-Encoding", "gzip;q=0, identity;q=0")
	deniedRec := httptest.NewRecorder()
	h.ServeHTTP(deniedRec, denied)
	if deniedRec.Code != http.StatusNotAcceptable {
		t.Errorf("all representations rejected: status got %d, want %d", deniedRec.Code, http.StatusNotAcceptable)
	}

	noTransform := httptest.NewRequest(http.MethodGet, "/asset", nil)
	noTransform.Header.Set("Accept-Encoding", "gzip")
	noTransform.Header.Set("Cache-Control", "public, no-transform")
	noTransformRec := httptest.NewRecorder()
	h.ServeHTTP(noTransformRec, noTransform)
	if got := noTransformRec.Header().Get("Content-Encoding"); got != "" {
		t.Errorf("no-transform encoding got %q, want identity", got)
	}
}

func TestAcceptEncodingRejectsAmbiguousAndMalformedEntries(t *testing.T) {
	tests := []struct {
		name   string
		header string
		coding string
		wantQ  int
	}{
		{name: "duplicate coding vetoes", header: "gzip;q=0, gzip;q=1", coding: "gzip", wantQ: 0},
		{name: "duplicate q parameter is invalid", header: "gzip;q=1;q=0", coding: "gzip", wantQ: 0},
		{name: "unsupported parameter is invalid", header: "gzip;level=9", coding: "gzip", wantQ: 0},
		{name: "invalid coding token is ignored", header: "gzip/deflate;q=1", coding: "gzip", wantQ: 0},
		{name: "later duplicate wildcard vetoes", header: "*;q=1, *;q=0", coding: "zstd", wantQ: 0},
		{name: "empty fraction", header: "gzip;q=1.", coding: "gzip", wantQ: 1000},
		{name: "valid coding token", header: "x_custom+codec;q=0.4", coding: "x_custom+codec", wantQ: 400},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := parseAcceptEncoding([]string{tc.header}).coding(tc.coding)
			if got != tc.wantQ {
				t.Errorf("quality got %d, want %d", got, tc.wantQ)
			}
		})
	}
}

func TestDecodeRequestPreservesStreamingThroughReverseProxy(t *testing.T) {
	release := make(chan struct{})
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	upstream := httptest.NewServer(DecodeRequest(64, 64)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Accept") != "text/event-stream" {
			http.Error(w, "missing event-stream accept", http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		if _, err := io.WriteString(w, "data: first\n\n"); err != nil {
			return
		}
		if err := http.NewResponseController(w).Flush(); err != nil {
			return
		}
		select {
		case <-release:
		case <-r.Context().Done():
		}
	})))
	t.Cleanup(func() {
		upstream.Close()
	})
	target, err := url.Parse(upstream.URL)
	if err != nil {
		t.Fatal(err)
	}
	proxy := httptest.NewServer(httputil.NewSingleHostReverseProxy(target))
	t.Cleanup(proxy.Close)
	defer close(release)

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, proxy.URL+"/events", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Accept", "text/event-stream")
	resp, err := proxy.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status got %d, want %d", resp.StatusCode, http.StatusOK)
	}
	if resp.Header.Get("Content-Type") != "text/event-stream" {
		t.Fatalf("Content-Type got %q, want text/event-stream", resp.Header.Get("Content-Type"))
	}
	line, err := bufio.NewReader(resp.Body).ReadString('\n')
	if err != nil {
		t.Fatalf("read first streamed line: %v", err)
	}
	if line != "data: first\n" {
		t.Errorf("first streamed line got %q, want %q", line, "data: first\n")
	}
}

func TestFileMergesVaryAndRejectsExcludedRoutes(t *testing.T) {
	h := File(fstest.MapFS{"asset": {Data: []byte("ok")}}, "asset")
	req := httptest.NewRequest(http.MethodGet, "/asset", nil)
	req.Header.Set("Accept-Encoding", "gzip")
	req.Header.Set("Content-Type", "application/grpc")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusNotFound {
		t.Errorf("gRPC static request got %d, want 404", rec.Code)
	}
	if len(rec.Header().Values("Vary")) != 0 {
		t.Errorf("excluded request received Vary: %v", rec.Header().Values("Vary"))
	}
}

func TestDecodeRequestBoundsAndExclusions(t *testing.T) {
	var received string
	called := false
	next := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		called = true
		b, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		received = string(b)
		w.WriteHeader(http.StatusNoContent)
	})
	h := DecodeRequest(128, 16)(next)

	var compressed bytes.Buffer
	zw := gzip.NewWriter(&compressed)
	if _, err := zw.Write([]byte("short body")); err != nil {
		t.Fatal(err)
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodPost, "/upload", bytes.NewReader(compressed.Bytes()))
	req.Header.Set("Content-Encoding", "gzip")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusNoContent || received != "short body" {
		t.Errorf("decoded request got status=%d body=%q", rec.Code, received)
	}

	var largeCompressed bytes.Buffer
	largeWriter := gzip.NewWriter(&largeCompressed)
	if _, err := largeWriter.Write([]byte(strings.Repeat("x", 17))); err != nil {
		t.Fatal(err)
	}
	if err := largeWriter.Close(); err != nil {
		t.Fatal(err)
	}
	tooLarge := httptest.NewRequest(http.MethodPost, "/upload", bytes.NewReader(largeCompressed.Bytes()))
	tooLarge.Header.Set("Content-Encoding", "gzip")
	tooLargeRec := httptest.NewRecorder()
	h.ServeHTTP(tooLargeRec, tooLarge)
	if tooLargeRec.Code != http.StatusRequestEntityTooLarge {
		t.Errorf("decoded limit got status %d, want %d", tooLargeRec.Code, http.StatusRequestEntityTooLarge)
	}

	identityTooLarge := httptest.NewRequest(http.MethodPost, "/upload", strings.NewReader(strings.Repeat("x", 17)))
	identityTooLargeRec := httptest.NewRecorder()
	h.ServeHTTP(identityTooLargeRec, identityTooLarge)
	if identityTooLargeRec.Code != http.StatusRequestEntityTooLarge {
		t.Errorf("identity limit got status %d, want %d", identityTooLargeRec.Code, http.StatusRequestEntityTooLarge)
	}

	var largeEncoded bytes.Buffer
	largeEncodedWriter := gzip.NewWriter(&largeEncoded)
	data := make([]byte, 512)
	for i := range data {
		data[i] = byte((i*i + 31*i) % 251)
	}
	if _, err := largeEncodedWriter.Write(data); err != nil {
		t.Fatal(err)
	}
	if err := largeEncodedWriter.Close(); err != nil {
		t.Fatal(err)
	}
	encodedLimitHandler := DecodeRequest(32, 1024)(next)
	encodedTooLarge := httptest.NewRequest(http.MethodPost, "/upload", bytes.NewReader(largeEncoded.Bytes()))
	encodedTooLarge.Header.Set("Content-Encoding", "gzip")
	encodedTooLargeRec := httptest.NewRecorder()
	encodedLimitHandler.ServeHTTP(encodedTooLargeRec, encodedTooLarge)
	if encodedTooLargeRec.Code != http.StatusRequestEntityTooLarge {
		t.Errorf("encoded limit got status %d, want %d (encoded bytes=%d)", encodedTooLargeRec.Code, http.StatusRequestEntityTooLarge, largeEncoded.Len())
	}

	called = false
	unsupported := httptest.NewRequest(http.MethodPost, "/upload", strings.NewReader("opaque"))
	unsupported.Header.Set("Content-Encoding", "br")
	unsupportedRec := httptest.NewRecorder()
	h.ServeHTTP(unsupportedRec, unsupported)
	if unsupportedRec.Code != http.StatusUnsupportedMediaType {
		t.Errorf("unsupported encoding got status %d, want %d", unsupportedRec.Code, http.StatusUnsupportedMediaType)
	}
	if called {
		t.Error("unsupported encoding reached handler")
	}

	excluded := httptest.NewRequest(http.MethodPost, "/grpc", strings.NewReader("opaque"))
	excluded.Header.Set("Content-Type", "application/grpc")
	excluded.Header.Set("Content-Encoding", "br")
	excludedRec := httptest.NewRecorder()
	h.ServeHTTP(excludedRec, excluded)
	if excludedRec.Code != http.StatusNoContent || received != "opaque" {
		t.Errorf("gRPC exclusion got status=%d body=%q", excludedRec.Code, received)
	}

	// Upgrades and CONNECT hand the connection to another protocol, so an
	// encoded body must pass through untouched rather than be decoded or
	// rejected with 415.
	bypass := []struct {
		name   string
		method string
		proto  int
		header map[string]string
	}{
		{name: "HTTP/1.1 upgrade", method: http.MethodGet, proto: 1, header: map[string]string{"Connection": "Upgrade", "Upgrade": "websocket"}},
		{name: "HTTP/2 extended CONNECT", method: http.MethodConnect, proto: 2, header: map[string]string{"Protocol": "websocket"}},
		{name: "CONNECT", method: http.MethodConnect, proto: 1},
	}
	for _, tc := range bypass {
		t.Run(tc.name, func(t *testing.T) {
			received = ""
			req := httptest.NewRequest(tc.method, "/socket", strings.NewReader("opaque"))
			req.ProtoMajor = tc.proto
			req.Header.Set("Content-Encoding", "br")
			for k, v := range tc.header {
				req.Header.Set(k, v)
			}
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if rec.Code != http.StatusNoContent || received != "opaque" {
				t.Errorf("got status=%d body=%q, want %d and the encoded body untouched", rec.Code, received, http.StatusNoContent)
			}
		})
	}
}

func TestParseQValues(t *testing.T) {
	tests := []struct {
		input string
		want  int
		ok    bool
	}{
		{input: "0", want: 0, ok: true},
		{input: "0.4", want: 400, ok: true},
		{input: "0.042", want: 42, ok: true},
		{input: "1.000", want: 1000, ok: true},
		{input: "1.001", ok: false},
		{input: "0.0000", ok: false},
		{input: "NaN", ok: false},
	}
	for _, tc := range tests {
		got, ok := parseQ(tc.input)
		if got != tc.want || ok != tc.ok {
			t.Errorf("parseQ(%q) got (%d, %v), want (%d, %v)", tc.input, got, ok, tc.want, tc.ok)
		}
	}
}

func FuzzParseAcceptEncoding(f *testing.F) {
	for _, seed := range []string{"gzip", "br;q=0.4, gzip;q=1", "*;q=0", "identity;q=0", "gzip;q=NaN", "gzip;q=0.1234"} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, header string) {
		q := parseAcceptEncoding([]string{header})
		for _, coding := range []string{"gzip", "br", "zstd", "identity"} {
			value := q.coding(coding)
			if value < 0 || value > 1000 {
				t.Fatalf("quality for %q is outside bounds: %d", coding, value)
			}
		}
		if q.identity() < 0 || q.identity() > 1000 {
			t.Fatalf("identity quality is outside bounds: %d", q.identity())
		}
	})
}

func FuzzDecodeRequestExclusions(f *testing.F) {
	f.Add("application/grpc", "br", "opaque")
	f.Add("application/json", "gzip", "plain")
	f.Add("text/plain", "zstd", "data")
	f.Fuzz(func(t *testing.T, contentType, contentEncoding, body string) {
		if len(body) > 128 {
			return
		}
		var got string
		next := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			b, _ := io.ReadAll(r.Body)
			got = string(b)
			w.WriteHeader(http.StatusNoContent)
		})
		req := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(body))
		req.Header.Set("Content-Type", contentType)
		req.Header.Set("Content-Encoding", contentEncoding)
		rec := httptest.NewRecorder()
		DecodeRequest(128, 128)(next).ServeHTTP(rec, req)
		if isExcludedRequest(req) && (rec.Code != http.StatusNoContent || got != body) {
			t.Fatalf("excluded request changed: status=%d body=%q", rec.Code, got)
		}
		if !isExcludedRequest(req) && rec.Code == http.StatusNoContent && len(got) > 128 {
			t.Fatalf("decoded body exceeded bound: %d", len(got))
		}
	})
}

func hasVary(h http.Header, token string) bool {
	for _, line := range h.Values("Vary") {
		for _, value := range strings.Split(line, ",") {
			if strings.EqualFold(strings.TrimSpace(value), token) {
				return true
			}
		}
	}
	return false
}
