//go:build !js || !wasm

package compresshttp

import (
	"compress/gzip"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/fstest"
)

type readerFromRecorder struct {
	*httptest.ResponseRecorder
	calls int
}

func (w *readerFromRecorder) ReadFrom(r io.Reader) (int64, error) {
	w.calls++
	return io.Copy(w.ResponseRecorder, r)
}

func TestFileKeepsReaderFromPath(t *testing.T) {
	h := File(fstest.MapFS{"a.txt": {Data: []byte("hello")}}, "a.txt", WithCacheControl("no-cache"))
	w := &readerFromRecorder{ResponseRecorder: httptest.NewRecorder()}
	h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/a.txt", nil))
	if w.calls != 1 || w.Body.String() != "hello" || w.Header().Get("Cache-Control") != "no-cache" {
		t.Fatalf("ReadFrom calls = %d, body = %q, headers = %v; want one call, hello, no-cache", w.calls, w.Body, w.Header())
	}
}

func TestDynamicKeepsReaderFromPathForIdentity(t *testing.T) {
	body := strings.Repeat("0123456789", 5000)
	for _, tc := range []struct {
		name, contentType, coding string
		wantReadFrom              bool
	}{
		{"binary is identity", "application/octet-stream", "", true},
		{"text is encoded", "text/plain", "gzip", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := Dynamic()(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", tc.contentType)
				if n, err := io.Copy(w, struct{ io.Reader }{strings.NewReader(body)}); err != nil || n != int64(len(body)) {
					t.Errorf("io.Copy = (%d, %v), want %d", n, err, len(body))
				}
			}))
			r := httptest.NewRequest(http.MethodGet, "/", nil)
			r.Header.Set("Accept-Encoding", "gzip")
			w := &readerFromRecorder{ResponseRecorder: httptest.NewRecorder()}
			h.ServeHTTP(w, r)
			if got := w.Header().Get("Content-Encoding"); got != tc.coding || (w.calls > 0) != tc.wantReadFrom {
				t.Fatalf("Content-Encoding = %q, ReadFrom calls = %d; want %q, used = %v", got, w.calls, tc.coding, tc.wantReadFrom)
			}
			var src io.Reader = w.Body
			if tc.coding == "gzip" {
				zr, err := gzip.NewReader(w.Body)
				if err != nil {
					t.Fatal(err)
				}
				src = zr
			}
			if got, err := io.ReadAll(src); err != nil || string(got) != body {
				t.Fatalf("decoded %d bytes, %v; want the original %d", len(got), err, len(body))
			}
		})
	}
}
