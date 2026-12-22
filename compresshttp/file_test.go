//go:build !js || !wasm

package compresshttp

import (
	"fmt"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"testing/fstest"
	"time"
)

// serveWith sends one request to h and returns the recorded response.
func serveWith(t *testing.T, h http.Handler, method, target string, header http.Header) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(method, target, nil)
	for key, values := range header {
		for _, value := range values {
			req.Header.Add(key, value)
		}
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

// plainFS hides the Seek method of every file it opens.
type plainFS struct{ fsys fs.FS }

type plainFile struct{ fs.File }

func (p plainFS) Open(name string) (fs.File, error) {
	f, err := p.fsys.Open(name)
	if err != nil {
		return nil, err
	}
	return plainFile{f}, nil
}

func TestFileETagIsStrongAndContentDerived(t *testing.T) {
	v1 := fstest.MapFS{"index.html": {Data: []byte("<p>Hello world</p>")}}
	v2 := fstest.MapFS{"index.html": {Data: []byte("<p>Hellp world</p>")}}
	tests := []struct {
		name     string
		fsys     fstest.MapFS
		header   http.Header
		wantCode int
	}{
		{name: "same size, different bytes change the tag", fsys: v2, header: http.Header{"If-None-Match": {etagOf(t, v1, "index.html")}}, wantCode: http.StatusOK},
		{name: "same bytes revalidate", fsys: v1, header: http.Header{"If-None-Match": {etagOf(t, v1, "index.html")}}, wantCode: http.StatusNotModified},
		{name: "strong If-Match succeeds", fsys: v1, header: http.Header{"If-Match": {etagOf(t, v1, "index.html")}}, wantCode: http.StatusOK},
		{name: "strong If-Match against new bytes fails", fsys: v2, header: http.Header{"If-Match": {etagOf(t, v1, "index.html")}}, wantCode: http.StatusPreconditionFailed},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			rec := serveWith(t, File(tc.fsys, "index.html"), http.MethodGet, "/index.html", tc.header)
			if rec.Code != tc.wantCode {
				t.Errorf("status got %d, want %d", rec.Code, tc.wantCode)
			}
			etag := rec.Header().Get("ETag")
			if strings.HasPrefix(etag, "W/") || !strings.HasPrefix(etag, `"`) {
				t.Errorf("ETag got %q, want a strong tag", etag)
			}
		})
	}

	fsys := fstest.MapFS{
		"a":    {Data: []byte("same")},
		"a.gz": {Data: []byte("same")},
	}
	plain := serveWith(t, File(fsys, "a"), http.MethodGet, "/a", nil).Header().Get("ETag")
	gz := serveWith(t, File(fsys, "a"), http.MethodGet, "/a", http.Header{"Accept-Encoding": {"gzip"}}).Header().Get("ETag")
	if plain == gz {
		t.Errorf("identical bytes under different codings share ETag %q", plain)
	}
}

// etagOf returns the identity-coding tag that File gives name in fsys.
func etagOf(t *testing.T, fsys fs.FS, name string) string {
	t.Helper()
	rec := serveWith(t, File(fsys, name), http.MethodGet, "/"+name, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("status got %d, want %d", rec.Code, http.StatusOK)
	}
	return rec.Header().Get("ETag")
}

func TestFileETagFollowsReplacedFiles(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "page.html")
	mod := time.Date(2026, time.December, 1, 0, 0, 0, 0, time.UTC)
	writeFile := func(body string, modTime time.Time) {
		t.Helper()
		if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Chtimes(path, modTime, modTime); err != nil {
			t.Fatal(err)
		}
	}
	writeFile("<p>v1</p>", mod)
	h := File(os.DirFS(dir), "page.html")
	first := serveWith(t, h, http.MethodGet, "/page.html", nil).Header().Get("ETag")

	writeFile("<p>v2</p>", mod.Add(time.Minute))
	second := serveWith(t, h, http.MethodGet, "/page.html", nil).Header().Get("ETag")
	if second == first {
		t.Fatalf("same-size replacement with new bytes kept ETag %q", first)
	}

	writeFile("<p>v3</p>", mod.Add(time.Hour))
	rec := serveWith(t, h, http.MethodGet, "/page.html", http.Header{"If-None-Match": {second}})
	if rec.Code != http.StatusOK || rec.Body.String() != "<p>v3</p>" {
		t.Errorf("stale tag after replacement got status=%d body=%q, want 200 and v3", rec.Code, rec.Body.String())
	}
}

func TestFileStrongTagsDriveRangeAndIfRange(t *testing.T) {
	mod := time.Date(2026, time.December, 20, 12, 0, 0, 0, time.UTC)
	fsys := fstest.MapFS{"blob.bin": {Data: []byte("0123456789"), ModTime: mod}}
	etag := etagOf(t, fsys, "blob.bin")
	tests := []struct {
		name     string
		header   http.Header
		wantCode int
		wantBody string
	}{
		{name: "matching If-Range resumes", header: http.Header{"Range": {"bytes=2-4"}, "If-Range": {etag}}, wantCode: http.StatusPartialContent, wantBody: "234"},
		{name: "stale If-Range sends whole body", header: http.Header{"Range": {"bytes=2-4"}, "If-Range": {`"stale"`}}, wantCode: http.StatusOK, wantBody: "0123456789"},
		{name: "weak If-Range never matches", header: http.Header{"Range": {"bytes=2-4"}, "If-Range": {"W/" + etag}}, wantCode: http.StatusOK, wantBody: "0123456789"},
		{name: "range without If-Range", header: http.Header{"Range": {"bytes=0-1"}}, wantCode: http.StatusPartialContent, wantBody: "01"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			rec := serveWith(t, File(fsys, "blob.bin"), http.MethodGet, "/blob.bin", tc.header)
			if rec.Code != tc.wantCode || rec.Body.String() != tc.wantBody {
				t.Errorf("got status=%d body=%q, want status=%d body=%q", rec.Code, rec.Body.String(), tc.wantCode, tc.wantBody)
			}
		})
	}
}

func TestFileZeroModTimeIsUnknown(t *testing.T) {
	past := time.Date(2020, time.January, 1, 0, 0, 0, 0, time.UTC).Format(http.TimeFormat)
	future := time.Date(2030, time.January, 1, 0, 0, 0, 0, time.UTC).Format(http.TimeFormat)
	tests := []struct {
		name     string
		header   http.Header
		wantCode int
	}{
		{name: "If-Modified-Since is ignored", header: http.Header{"If-Modified-Since": {future}}, wantCode: http.StatusOK},
		{name: "If-Unmodified-Since is ignored", header: http.Header{"If-Unmodified-Since": {past}}, wantCode: http.StatusOK},
	}
	fsys := fstest.MapFS{"asset.js": {Data: []byte("x")}}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			rec := serveWith(t, File(fsys, "asset.js"), http.MethodGet, "/asset.js", tc.header)
			if rec.Code != tc.wantCode {
				t.Errorf("status got %d, want %d", rec.Code, tc.wantCode)
			}
			if got := rec.Header().Get("Last-Modified"); got != "" {
				t.Errorf("Last-Modified got %q, want none", got)
			}
		})
	}
}

func TestFileNonSeekableFilesGetInternalError(t *testing.T) {
	fsys := plainFS{fstest.MapFS{
		"asset":    {Data: []byte("plain")},
		"asset.gz": {Data: []byte("zip")},
	}}
	tests := []struct {
		name   string
		opts   []FileOption
		header http.Header
	}{
		{name: "200", header: http.Header{"Accept-Encoding": {"gzip"}}},
		{name: "configured status", opts: []FileOption{WithStatus(http.StatusNotFound)}, header: http.Header{"Accept-Encoding": {"gzip"}}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			rec := serveWith(t, File(fsys, "asset", tc.opts...), http.MethodGet, "/asset", tc.header)
			if rec.Code != http.StatusInternalServerError {
				t.Errorf("status got %d, want %d", rec.Code, http.StatusInternalServerError)
			}
			if got := rec.Header().Get("Content-Encoding"); got != "" {
				t.Errorf("error response carries Content-Encoding %q", got)
			}
		})
	}
}

func TestFileConfiguredStatusIgnoresConditionalsAndRanges(t *testing.T) {
	mod := time.Date(2026, time.December, 20, 12, 0, 0, 0, time.UTC)
	fsys := fstest.MapFS{
		"404.html":    {Data: []byte("<h1>missing</h1>"), ModTime: mod},
		"404.html.gz": {Data: []byte("gz-missing"), ModTime: mod},
	}
	etag := etagOf(t, fstest.MapFS{"404.html": {Data: []byte("<h1>missing</h1>"), ModTime: mod}}, "404.html")
	h := File(fsys, "404.html", WithStatus(http.StatusNotFound))
	tests := []struct {
		name         string
		method       string
		header       http.Header
		wantEncoding string
		wantBody     string
	}{
		{name: "plain GET", method: http.MethodGet, wantBody: "<h1>missing</h1>"},
		{name: "matching If-None-Match", method: http.MethodGet, header: http.Header{"If-None-Match": {etag}}, wantBody: "<h1>missing</h1>"},
		{name: "matching If-Match", method: http.MethodGet, header: http.Header{"If-Match": {etag}}, wantBody: "<h1>missing</h1>"},
		{name: "failing If-Match", method: http.MethodGet, header: http.Header{"If-Match": {`"other"`}}, wantBody: "<h1>missing</h1>"},
		{name: "past If-Unmodified-Since", method: http.MethodGet, header: http.Header{"If-Unmodified-Since": {"Mon, 01 Jan 2001 00:00:00 GMT"}}, wantBody: "<h1>missing</h1>"},
		{name: "Range", method: http.MethodGet, header: http.Header{"Range": {"bytes=0-3"}}, wantBody: "<h1>missing</h1>"},
		{name: "negotiates gzip", method: http.MethodGet, header: http.Header{"Accept-Encoding": {"gzip"}}, wantEncoding: "gzip", wantBody: "gz-missing"},
		{name: "HEAD sends no body", method: http.MethodHead, header: http.Header{"Accept-Encoding": {"gzip"}}, wantEncoding: "gzip"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			rec := serveWith(t, h, tc.method, "/404.html", tc.header)
			if rec.Code != http.StatusNotFound {
				t.Errorf("status got %d, want %d", rec.Code, http.StatusNotFound)
			}
			if got := rec.Header().Get("Content-Encoding"); got != tc.wantEncoding {
				t.Errorf("Content-Encoding got %q, want %q", got, tc.wantEncoding)
			}
			if tc.method == http.MethodHead {
				if rec.Body.Len() != 0 {
					t.Errorf("HEAD body got %q, want empty", rec.Body.String())
				}
			} else if got := rec.Body.String(); got != tc.wantBody {
				t.Errorf("body got %q, want %q", got, tc.wantBody)
			}
			if got := rec.Header().Get("Content-Length"); got == "" {
				t.Error("Content-Length missing")
			}
			if got := rec.Header().Get("Accept-Ranges"); got != "" {
				t.Errorf("Accept-Ranges got %q, want none", got)
			}
		})
	}
}

func TestFileInvalidStatusRespondsInternalError(t *testing.T) {
	fsys := fstest.MapFS{"asset": {Data: []byte("x")}}
	for _, code := range []int{0, 99, 600, http.StatusNoContent, http.StatusResetContent, http.StatusPartialContent, http.StatusNotModified} {
		t.Run(fmt.Sprint(code), func(t *testing.T) {
			rec := serveWith(t, File(fsys, "asset", WithStatus(code)), http.MethodGet, "/asset", nil)
			if rec.Code != http.StatusInternalServerError {
				t.Errorf("status got %d, want %d", rec.Code, http.StatusInternalServerError)
			}
		})
	}
	rec := serveWith(t, File(fsys, "asset", WithStatus(http.StatusOK)), http.MethodGet, "/asset", nil)
	if rec.Code != http.StatusOK || rec.Body.String() != "x" {
		t.Errorf("valid status 200 got %d %q", rec.Code, rec.Body.String())
	}
}

func TestFileCacheControlOnlyOnCacheableResponses(t *testing.T) {
	mod := time.Date(2026, time.December, 20, 12, 0, 0, 0, time.UTC)
	fsys := fstest.MapFS{
		"asset.js":    {Data: []byte("identity"), ModTime: mod},
		"asset.js.gz": {Data: []byte("zip"), ModTime: mod},
		"page":        {Data: []byte("page"), ModTime: mod},
		"page.gz":     {Data: []byte("zip"), ModTime: mod},
	}
	const policy = "public, max-age=60"
	gzipTag := serveWith(t, File(fsys, "asset.js"), http.MethodGet, "/", http.Header{"Accept-Encoding": {"gzip"}}).Header().Get("ETag")
	tests := []struct {
		name     string
		target   string
		opts     []FileOption
		method   string
		header   http.Header
		wantCode int
		want     bool
	}{
		{name: "200", target: "asset.js", method: http.MethodGet, wantCode: http.StatusOK, want: true},
		{name: "304", target: "asset.js", method: http.MethodGet, header: http.Header{"If-None-Match": {gzipTag}, "Accept-Encoding": {"gzip"}}, wantCode: http.StatusNotModified, want: true},
		{name: "206", target: "asset.js", method: http.MethodGet, header: http.Header{"Range": {"bytes=0-1"}}, wantCode: http.StatusPartialContent, want: true},
		{name: "412", target: "asset.js", method: http.MethodGet, header: http.Header{"If-Match": {`"stale"`}}, wantCode: http.StatusPreconditionFailed},
		{name: "416", target: "asset.js", method: http.MethodGet, header: http.Header{"Range": {"bytes=900-"}}, wantCode: http.StatusRequestedRangeNotSatisfiable},
		{name: "405", target: "asset.js", method: http.MethodPost, wantCode: http.StatusMethodNotAllowed},
		{name: "406", target: "page", method: http.MethodGet, header: http.Header{"Accept-Encoding": {"gzip;q=0, identity;q=0"}}, wantCode: http.StatusNotAcceptable},
		{name: "404 missing", target: "missing", method: http.MethodGet, wantCode: http.StatusNotFound},
		{name: "configured 404 body", target: "page", opts: []FileOption{WithStatus(http.StatusNotFound)}, method: http.MethodGet, wantCode: http.StatusNotFound, want: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			opts := append([]FileOption{WithCacheControl(policy)}, tc.opts...)
			rec := serveWith(t, File(fsys, tc.target, opts...), tc.method, "/", tc.header)
			if rec.Code != tc.wantCode {
				t.Fatalf("status got %d, want %d", rec.Code, tc.wantCode)
			}
			got := rec.Header().Get("Cache-Control")
			if tc.want && got != policy {
				t.Errorf("Cache-Control got %q, want %q", got, policy)
			}
			if !tc.want && got != "" {
				t.Errorf("Cache-Control got %q on status %d, want none", got, tc.wantCode)
			}
		})
	}
}

func TestFileVaryOptions(t *testing.T) {
	fsys := fstest.MapFS{"asset": {Data: []byte("x")}}
	tests := []struct {
		name     string
		opts     []FileOption
		wantVary []string
		wantCode int
	}{
		{name: "adds field after Accept-Encoding", opts: []FileOption{WithVary("Cookie")}, wantVary: []string{"Accept-Encoding", "Cookie"}, wantCode: http.StatusOK},
		{name: "duplicates are skipped", opts: []FileOption{WithVary("accept-encoding", "Cookie"), WithVary("cookie")}, wantVary: []string{"Accept-Encoding", "Cookie"}, wantCode: http.StatusOK},
		{name: "star is rejected", opts: []FileOption{WithVary("*")}, wantCode: http.StatusInternalServerError},
		{name: "non token is rejected", opts: []FileOption{WithVary("Bad Field")}, wantCode: http.StatusInternalServerError},
		{name: "empty field is rejected", opts: []FileOption{WithVary("")}, wantCode: http.StatusInternalServerError},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			rec := serveWith(t, File(fsys, "asset", tc.opts...), http.MethodGet, "/asset", nil)
			if rec.Code != tc.wantCode {
				t.Fatalf("status got %d, want %d", rec.Code, tc.wantCode)
			}
			for _, field := range tc.wantVary {
				if !hasVary(rec.Header(), field) {
					t.Errorf("Vary got %q, want %q", rec.Header().Values("Vary"), field)
				}
			}
			if tc.wantCode == http.StatusOK {
				for _, field := range tc.wantVary {
					if n := countVary(rec.Header(), field); n != 1 {
						t.Errorf("Vary %q appears %d times in %q, want once", field, n, rec.Header().Values("Vary"))
					}
				}
			}
		})
	}
}

func TestFileContentTypeOption(t *testing.T) {
	fsys := fstest.MapFS{
		"notes.txt": {Data: []byte("<p>hi</p>")},
		"page.html": {Data: []byte("<p>hi</p>")},
	}
	tests := []struct {
		name     string
		target   string
		opts     []FileOption
		wantType string
		wantCode int
	}{
		{name: "extension default", target: "notes.txt", wantType: "text/plain; charset=utf-8", wantCode: http.StatusOK},
		{name: "override replaces extension", target: "notes.txt", opts: []FileOption{WithContentType("text/html; charset=utf-8")}, wantType: "text/html; charset=utf-8", wantCode: http.StatusOK},
		{name: "empty value is ignored", target: "page.html", opts: []FileOption{WithContentType("")}, wantType: "text/html; charset=utf-8", wantCode: http.StatusOK},
		{name: "invalid value is rejected", target: "page.html", opts: []FileOption{WithContentType("not a type")}, wantCode: http.StatusInternalServerError},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			rec := serveWith(t, File(fsys, tc.target, tc.opts...), http.MethodGet, "/", nil)
			if rec.Code != tc.wantCode {
				t.Fatalf("status got %d, want %d", rec.Code, tc.wantCode)
			}
			if tc.wantCode == http.StatusOK {
				if got := rec.Header().Get("Content-Type"); got != tc.wantType {
					t.Errorf("Content-Type got %q, want %q", got, tc.wantType)
				}
			}
		})
	}
}

func TestFileInvalidOptionsRespondInternalError(t *testing.T) {
	fsys := fstest.MapFS{
		"x.jpg":  {Data: []byte("jpeg")},
		"x.webp": {Data: []byte("webp")},
	}
	tests := []struct {
		name string
		opts []FileOption
	}{
		{name: "cache control with CRLF", opts: []FileOption{WithCacheControl("public\r\nSet-Cookie: x")}},
		{name: "alternate without slash", opts: []FileOption{WithAlternate("image", "x.webp")}},
		{name: "alternate wildcard", opts: []FileOption{WithAlternate("image/*", "x.webp")}},
		{name: "alternate with parameter", opts: []FileOption{WithAlternate("image/webp; q=1", "x.webp")}},
		{name: "alternate traversal", opts: []FileOption{WithAlternate("image/webp", "../x.webp")}},
		{name: "alternate dot", opts: []FileOption{WithAlternate("image/webp", ".")}},
		{name: "duplicate alternate media type", opts: []FileOption{WithAlternate("image/webp", "x.webp"), WithAlternate("image/webp", "y.webp")}},
		{name: "invalid status after valid", opts: []FileOption{WithStatus(200), WithStatus(204)}},
		{name: "invalid option is not forgotten", opts: []FileOption{WithStatus(999), WithCacheControl("public")}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			rec := serveWith(t, File(fsys, "x.jpg", tc.opts...), http.MethodGet, "/x.jpg", nil)
			if rec.Code != http.StatusInternalServerError {
				t.Errorf("status got %d, want %d", rec.Code, http.StatusInternalServerError)
			}
		})
	}
}

func TestFileNilOptionIsIgnored(t *testing.T) {
	fsys := fstest.MapFS{"asset": {Data: []byte("x")}}
	rec := serveWith(t, File(fsys, "asset", nil, WithCacheControl("no-cache")), http.MethodGet, "/asset", nil)
	if rec.Code != http.StatusOK || rec.Header().Get("Cache-Control") != "no-cache" {
		t.Errorf("got status=%d Cache-Control=%q", rec.Code, rec.Header().Get("Cache-Control"))
	}
}

func alternateFixture() fstest.MapFS {
	return fstest.MapFS{
		"x.jpg":     {Data: []byte("jpeg")},
		"x.webp":    {Data: []byte("webp")},
		"x.avif":    {Data: []byte("avif")},
		"x.webp.br": {Data: []byte("webp-br")},
	}
}

func TestFileAlternateNegotiation(t *testing.T) {
	tests := []struct {
		name     string
		accept   []string
		drop     []string
		wantType string
		wantBody string
	}{
		{name: "no Accept header", wantType: "image/jpeg", wantBody: "jpeg"},
		{name: "explicit webp", accept: []string{"image/webp"}, wantType: "image/webp", wantBody: "webp"},
		{name: "browser list ties to option order", accept: []string{"image/avif,image/webp,image/apng,image/*,*/*;q=0.8"}, wantType: "image/avif", wantBody: "avif"},
		{name: "wildcards are not explicit", accept: []string{"image/*,*/*"}, wantType: "image/jpeg", wantBody: "jpeg"},
		{name: "q zero excludes the alternate", accept: []string{"image/webp;q=0"}, wantType: "image/jpeg", wantBody: "jpeg"},
		{name: "highest q wins", accept: []string{"image/avif;q=0.5, image/webp;q=0.9"}, wantType: "image/webp", wantBody: "webp"},
		{name: "case and spacing", accept: []string{"IMAGE/WEBP ; Q=0.7"}, wantType: "image/webp", wantBody: "webp"},
		{name: "fallback strictly higher wins", accept: []string{"image/jpeg;q=0.9, image/webp;q=0.8"}, wantType: "image/jpeg", wantBody: "jpeg"},
		{name: "tie goes to alternate", accept: []string{"image/jpeg;q=0.9, image/webp;q=0.9"}, wantType: "image/webp", wantBody: "webp"},
		{name: "fallback q zero", accept: []string{"image/jpeg;q=0, image/webp;q=0.1"}, wantType: "image/webp", wantBody: "webp"},
		{name: "malformed q is skipped", accept: []string{"image/webp;q=abc"}, wantType: "image/jpeg", wantBody: "jpeg"},
		{name: "malformed parameter is skipped", accept: []string{"image/webp;level"}, wantType: "image/jpeg", wantBody: "jpeg"},
		{name: "multiple header lines", accept: []string{"image/*", "image/webp"}, wantType: "image/webp", wantBody: "webp"},
		{name: "non-q parameters are ignored", accept: []string{"image/webp;level=1;q=0.5"}, wantType: "image/webp", wantBody: "webp"},
		{name: "repeated range vetoes itself", accept: []string{"image/webp;q=0.5, image/webp;q=0.6"}, wantType: "image/jpeg", wantBody: "jpeg"},
		{name: "missing best alternate is skipped", accept: []string{"image/avif, image/webp;q=0.5"}, drop: []string{"x.avif"}, wantType: "image/webp", wantBody: "webp"},
		{name: "all alternates missing", accept: []string{"image/avif, image/webp"}, drop: []string{"x.avif", "x.webp"}, wantType: "image/jpeg", wantBody: "jpeg"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			fsys := alternateFixture()
			for _, name := range tc.drop {
				delete(fsys, name)
			}
			h := File(fsys, "x.jpg", WithAlternate("image/avif", "x.avif"), WithAlternate("image/webp", "x.webp"))
			header := http.Header{"Accept": tc.accept}
			rec := serveWith(t, h, http.MethodGet, "/x.jpg", header)
			if rec.Code != http.StatusOK {
				t.Fatalf("status got %d, want %d", rec.Code, http.StatusOK)
			}
			if got := rec.Header().Get("Content-Type"); got != tc.wantType {
				t.Errorf("Content-Type got %q, want %q", got, tc.wantType)
			}
			if got := rec.Body.String(); got != tc.wantBody {
				t.Errorf("body got %q, want %q", got, tc.wantBody)
			}
			if !hasVary(rec.Header(), "Accept") {
				t.Errorf("Vary got %q, want Accept", rec.Header().Values("Vary"))
			}
		})
	}
}

func TestFileAlternateRepresentationsKeepValidatorsAndRanges(t *testing.T) {
	fsys := alternateFixture()
	h := File(fsys, "x.jpg", WithAlternate("image/webp", "x.webp"))
	webp := http.Header{"Accept": {"image/webp"}}

	first := serveWith(t, h, http.MethodGet, "/x.jpg", webp)
	jpeg := serveWith(t, h, http.MethodGet, "/x.jpg", nil)
	webpTag := first.Header().Get("ETag")
	jpegTag := jpeg.Header().Get("ETag")
	if webpTag == "" || webpTag == jpegTag {
		t.Fatalf("representations share ETag: webp=%q jpeg=%q", webpTag, jpegTag)
	}

	tests := []struct {
		name     string
		header   http.Header
		wantCode int
		wantType string
	}{
		{name: "webp tag revalidates webp", header: http.Header{"Accept": {"image/webp"}, "If-None-Match": {webpTag}}, wantCode: http.StatusNotModified},
		{name: "webp tag does not match jpeg", header: http.Header{"If-None-Match": {webpTag}}, wantCode: http.StatusOK, wantType: "image/jpeg"},
		{name: "webp range", header: http.Header{"Accept": {"image/webp"}, "Range": {"bytes=0-1"}}, wantCode: http.StatusPartialContent, wantType: "image/webp"},
		{name: "webp If-Match", header: http.Header{"Accept": {"image/webp"}, "If-Match": {webpTag}}, wantCode: http.StatusOK, wantType: "image/webp"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			rec := serveWith(t, h, http.MethodGet, "/x.jpg", tc.header)
			if rec.Code != tc.wantCode {
				t.Errorf("status got %d, want %d", rec.Code, tc.wantCode)
			}
			if tc.wantType != "" && rec.Header().Get("Content-Type") != tc.wantType {
				t.Errorf("Content-Type got %q, want %q", rec.Header().Get("Content-Type"), tc.wantType)
			}
			if !hasVary(rec.Header(), "Accept") {
				t.Errorf("Vary got %q, want Accept on status %d", rec.Header().Values("Vary"), rec.Code)
			}
		})
	}

	br := serveWith(t, h, http.MethodGet, "/x.jpg", http.Header{"Accept": {"image/webp"}, "Accept-Encoding": {"br"}})
	if br.Header().Get("Content-Encoding") != "br" || br.Body.String() != "webp-br" || br.Header().Get("Content-Type") != "image/webp" {
		t.Errorf("precompressed alternate got encoding=%q type=%q body=%q", br.Header().Get("Content-Encoding"), br.Header().Get("Content-Type"), br.Body.String())
	}
}

func TestFileAlternateRejectedEncodingKeepsAccept(t *testing.T) {
	fsys := fstest.MapFS{
		"x.jpg":  {Data: []byte("jpeg")},
		"x.webp": {Data: []byte("webp")},
	}
	h := File(fsys, "x.jpg", WithAlternate("image/webp", "x.webp"))
	rec := serveWith(t, h, http.MethodGet, "/x.jpg", http.Header{"Accept": {"image/webp"}, "Accept-Encoding": {"gzip;q=0, identity;q=0"}})
	if rec.Code != http.StatusNotAcceptable {
		t.Errorf("status got %d, want %d", rec.Code, http.StatusNotAcceptable)
	}
	if !hasVary(rec.Header(), "Accept") || !hasVary(rec.Header(), "Accept-Encoding") {
		t.Errorf("406 Vary got %q, want Accept and Accept-Encoding", rec.Header().Values("Vary"))
	}
}

func TestFileAlternateWithConfiguredStatus(t *testing.T) {
	fsys := alternateFixture()
	h := File(fsys, "x.jpg", WithStatus(http.StatusNotFound), WithAlternate("image/webp", "x.webp"))
	rec := serveWith(t, h, http.MethodGet, "/missing", http.Header{"Accept": {"image/webp"}, "Range": {"bytes=0-1"}})
	if rec.Code != http.StatusNotFound || rec.Body.String() != "webp" || rec.Header().Get("Content-Type") != "image/webp" {
		t.Errorf("got status=%d type=%q body=%q, want 404 webp body", rec.Code, rec.Header().Get("Content-Type"), rec.Body.String())
	}
	if rec.Header().Get("Accept-Ranges") != "" {
		t.Errorf("Accept-Ranges got %q, want none", rec.Header().Get("Accept-Ranges"))
	}
}

func TestFileConcurrentRequestsShareOneTag(t *testing.T) {
	fsys := alternateFixture()
	h := File(fsys, "x.jpg", WithAlternate("image/webp", "x.webp"))
	const workers = 16
	tags := make([]string, workers)
	var wg sync.WaitGroup
	for i := range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			rec := serveWith(t, h, http.MethodGet, "/x.jpg", http.Header{"Accept": {"image/webp"}})
			if rec.Code != http.StatusOK || rec.Body.String() != "webp" {
				t.Errorf("worker %d got status=%d body=%q", i, rec.Code, rec.Body.String())
			}
			tags[i] = rec.Header().Get("ETag")
		}()
	}
	wg.Wait()
	for i, tag := range tags {
		if tag != tags[0] || tag == "" {
			t.Fatalf("worker %d tag got %q, want %q", i, tag, tags[0])
		}
	}
}

func TestParseAcceptQuality(t *testing.T) {
	tests := []struct {
		name   string
		values []string
		media  string
		want   int
	}{
		{name: "absent", values: []string{"text/html"}, media: "image/webp", want: 0},
		{name: "default weight", values: []string{"image/webp"}, media: "image/webp", want: 1000},
		{name: "decimal", values: []string{"image/webp;q=0.25"}, media: "image/webp", want: 250},
		{name: "zero", values: []string{"image/webp;q=0"}, media: "image/webp", want: 0},
		{name: "wildcard never explicit", values: []string{"image/*;q=1"}, media: "image/webp", want: 0},
		{name: "media params on lookup ignored", values: []string{"image/webp;q=0.4"}, media: "image/webp; charset=x", want: 400},
		{name: "q after extension", values: []string{"image/webp;foo=1;q=0.3"}, media: "image/webp", want: 300},
		{name: "q with extension after", values: []string{"image/webp;q=0.3;foo"}, media: "image/webp", want: 300},
		{name: "invalid q", values: []string{"image/webp;q=2"}, media: "image/webp", want: 0},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := parseAccept(tc.values).quality(tc.media)
			if got != tc.want {
				t.Errorf("quality got %d, want %d", got, tc.want)
			}
		})
	}
}

func FuzzParseAccept(f *testing.F) {
	for _, seed := range []string{"image/webp", "image/*;q=0.5, */*", "image/webp;q=0;q=1", "x/y;q=0.1234", ";;,,"} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, header string) {
		accept := parseAccept([]string{header})
		for media, value := range accept {
			if value < 0 || value > 1000 {
				t.Fatalf("quality for %q outside bounds: %d", media, value)
			}
			if media != strings.ToLower(media) || strings.Contains(media, "*") {
				t.Fatalf("media range %q is not an explicit lowercase range", media)
			}
		}
	})
}

func countVary(h http.Header, token string) int {
	n := 0
	for _, line := range h.Values("Vary") {
		for _, value := range strings.Split(line, ",") {
			if strings.EqualFold(strings.TrimSpace(value), token) {
				n++
			}
		}
	}
	return n
}
