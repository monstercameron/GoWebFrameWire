//go:build !js || !wasm

// Package compresshttp serves explicitly selected precompressed files and
// decodes bounded compressed request bodies for opted-in routes.
package compresshttp

import (
	"bytes"
	"errors"
	"io"
	"io/fs"
	"net/http"
	"strings"
	"time"

	"github.com/monstercameron/GoWebFrameWerks/app"
)

type encoding struct {
	name string
	ext  string
}

var encodings = [...]encoding{{"zstd", ".zst"}, {"br", ".br"}, {"gzip", ".gz"}}

// DecodeRequest wraps one opted-in route with Werks' bounded request decoder.
// The encoded and decoded limits are independent byte ceilings. Supported
// request encodings are gzip, deflate and identity. gRPC, event streams,
// CONNECT and HTTP upgrades bypass decoding. Identity request bodies are
// buffered under the smaller configured byte limit. Use this only on bounded,
// non-sensitive routes that accept complete request bodies, never on streams.
func DecodeRequest(maxEncodedBytes, maxDecodedBytes int64) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		if next == nil {
			return nil
		}
		decode := app.PayloadMiddleware(app.PayloadConfig{
			MaxCompressedBytes:   maxEncodedBytes,
			MaxDecompressedBytes: maxDecodedBytes,
			AllowedEncodings:     []string{"gzip", "deflate", "identity"},
		})
		decoded := decode(next)
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if isExcludedRequest(r) {
				next.ServeHTTP(w, r)
				return
			}
			if identityRequestBody(r) {
				limit := maxDecodedBytes
				if limit <= 0 {
					limit = app.DefaultMaxDecompressedBytes
				}
				encodedLimit := maxEncodedBytes
				if encodedLimit <= 0 {
					encodedLimit = app.DefaultMaxCompressedBytes
				}
				if encodedLimit < limit {
					limit = encodedLimit
				}
				if err := bufferIdentityBody(w, r, limit); err != nil {
					var tooLarge *http.MaxBytesError
					if errors.As(err, &tooLarge) {
						http.Error(w, "request body exceeds limit", http.StatusRequestEntityTooLarge)
						return
					}
					http.Error(w, "unable to read request body", http.StatusBadRequest)
					return
				}
			}
			decoded.ServeHTTP(w, r)
		})
	}
}

func identityRequestBody(r *http.Request) bool {
	values := r.Header.Values("Content-Encoding")
	if len(values) == 0 {
		return true
	}
	for _, line := range values {
		for _, coding := range strings.Split(line, ",") {
			if !strings.EqualFold(strings.TrimSpace(coding), "identity") {
				return false
			}
		}
	}
	return true
}

func bufferIdentityBody(w http.ResponseWriter, r *http.Request, limit int64) error {
	if r.Body == nil {
		return nil
	}
	body := http.MaxBytesReader(w, r.Body, limit)
	data, err := io.ReadAll(body)
	closeErr := body.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	r.Body = io.NopCloser(bytes.NewReader(data))
	r.ContentLength = int64(len(data))
	return nil
}

func isExcludedRequest(r *http.Request) bool {
	if r == nil || r.Method == http.MethodConnect || r.Header.Get("Upgrade") != "" ||
		r.ProtoMajor == 2 && strings.EqualFold(r.Header.Get("Protocol"), "websocket") {
		return true
	}
	ct := strings.ToLower(strings.TrimSpace(r.Header.Get("Content-Type")))
	if strings.HasPrefix(ct, "application/grpc") {
		return true
	}
	for _, accept := range r.Header.Values("Accept") {
		for _, part := range strings.Split(accept, ",") {
			if strings.EqualFold(strings.TrimSpace(strings.SplitN(part, ";", 2)[0]), "text/event-stream") {
				return true
			}
		}
	}
	return false
}

// selection is an opened representation chosen for one request. The caller
// closes file.
type selection struct {
	coding string
	path   string
	file   fs.File
	info   fs.FileInfo
}

// selectFile opens the best available file for name that the Accept-Encoding
// values allow. It returns false when no candidate is acceptable and present.
func selectFile(fsys fs.FS, name string, values []string, bypass bool) (selection, bool) {
	quality := parseAcceptEncoding(values)
	type candidate struct {
		coding string
		path   string
		q      int
		order  int
	}
	var candidates []candidate
	for i, enc := range encodings {
		q := quality.coding(enc.name)
		if bypass {
			q = 0
		}
		if q > 0 {
			candidates = append(candidates, candidate{enc.name, name + enc.ext, q, i})
		}
	}
	identityQ := quality.identity()
	if bypass {
		candidates = nil
	}
	if identityQ > 0 {
		candidates = append(candidates, candidate{"", name, identityQ, len(encodings)})
	}
	for i := 0; i < len(candidates); i++ {
		for j := i + 1; j < len(candidates); j++ {
			if candidates[j].q > candidates[i].q || candidates[j].q == candidates[i].q && candidates[j].order < candidates[i].order {
				candidates[i], candidates[j] = candidates[j], candidates[i]
			}
		}
	}
	for _, c := range candidates {
		f, err := fsys.Open(c.path)
		if err != nil {
			continue
		}
		info, err := f.Stat()
		if err != nil || !info.Mode().IsRegular() {
			_ = f.Close()
			continue
		}
		return selection{coding: c.coding, path: c.path, file: f, info: info}, true
	}
	return selection{}, false
}

type encodingQuality struct {
	values   map[string]int
	wildcard int
	hasStar  bool
}

func parseAcceptEncoding(values []string) encodingQuality {
	q := encodingQuality{values: make(map[string]int)}
	for _, header := range values {
		for _, item := range strings.Split(header, ",") {
			fields := strings.Split(item, ";")
			coding := strings.ToLower(strings.TrimSpace(fields[0]))
			if !validCoding(coding) {
				continue
			}
			weight := 1000
			valid := true
			seenQ := false
			for _, param := range fields[1:] {
				k, v, ok := strings.Cut(strings.TrimSpace(param), "=")
				if !ok || !strings.EqualFold(strings.TrimSpace(k), "q") || seenQ {
					valid = false
					break
				}
				seenQ = true
				var good bool
				weight, good = parseQ(strings.TrimSpace(v))
				if !good {
					valid = false
					break
				}
			}
			if !valid {
				continue
			}
			// Duplicate entries have no defined precedence. Treat the coding as
			// unacceptable so an ambiguous list cannot override an explicit veto.
			if _, seen := q.values[coding]; seen || (coding == "*" && q.hasStar) {
				weight = 0
			}
			if coding == "*" {
				q.wildcard, q.hasStar = weight, true
			} else {
				q.values[coding] = weight
			}
		}
	}
	return q
}

func validCoding(coding string) bool {
	if coding == "*" {
		return true
	}
	if coding == "" {
		return false
	}
	for i := 0; i < len(coding); i++ {
		c := coding[i]
		if c >= 'a' && c <= 'z' || c >= '0' && c <= '9' {
			continue
		}
		if strings.ContainsRune("!#$%&'*+-.^_`|~", rune(c)) {
			continue
		}
		return false
	}
	return true
}

func (q encodingQuality) coding(name string) int {
	if v, ok := q.values[name]; ok {
		return v
	}
	if q.hasStar {
		return q.wildcard
	}
	return 0
}

func (q encodingQuality) identity() int {
	if v, ok := q.values["identity"]; ok {
		return v
	}
	if q.hasStar && q.wildcard == 0 {
		return 0
	}
	return 1000
}

func parseQ(s string) (int, bool) {
	if s == "0" {
		return 0, true
	}
	if s == "1" {
		return 1000, true
	}
	if len(s) < 2 || s[1] != '.' || len(s) > 5 {
		return 0, false
	}
	whole := s[0]
	if whole != '0' && whole != '1' {
		return 0, false
	}
	fraction := s[2:]
	n := 0
	for _, c := range fraction {
		if c < '0' || c > '9' || whole == '1' && c != '0' {
			return 0, false
		}
		n = n*10 + int(c-'0')
	}
	for range 3 - len(fraction) {
		n *= 10
	}
	if whole == '1' {
		return 1000, true
	}
	return n, true
}

func addVary(h http.Header, token string) {
	for _, line := range h.Values("Vary") {
		for _, value := range strings.Split(line, ",") {
			if strings.TrimSpace(value) == "*" || strings.EqualFold(strings.TrimSpace(value), token) {
				return
			}
		}
	}
	h.Add("Vary", token)
}

func noTransform(values []string) bool {
	for _, line := range values {
		for _, directive := range strings.Split(line, ",") {
			if strings.EqualFold(strings.TrimSpace(strings.SplitN(directive, "=", 2)[0]), "no-transform") {
				return true
			}
		}
	}
	return false
}

// anyRepresentation reports whether any candidate file exists for reps, so
// a request that every coding rejects can receive 406 instead of 404.
func anyRepresentation(fsys fs.FS, reps []representation) bool {
	for _, rep := range reps {
		for _, candidate := range []string{rep.name, rep.name + ".zst", rep.name + ".br", rep.name + ".gz"} {
			info, err := fs.Stat(fsys, candidate)
			if err == nil && info.Mode().IsRegular() {
				return true
			}
		}
	}
	return false
}

func preconditionFailed(r *http.Request, etag string, modTime time.Time) bool {
	if values := r.Header.Values("If-Match"); len(values) > 0 && !etagListMatches(values, etag, true) {
		return true
	}
	if r.Header.Get("If-Match") == "" {
		if since := r.Header.Get("If-Unmodified-Since"); since != "" && !modTime.IsZero() {
			if t, err := http.ParseTime(since); err == nil && modTime.Truncate(time.Second).After(t) {
				return true
			}
		}
	}
	return false
}

func notModified(r *http.Request, etag string) bool {
	if values := r.Header.Values("If-None-Match"); len(values) > 0 {
		return etagListMatches(values, etag, false) && (r.Method == http.MethodGet || r.Method == http.MethodHead)
	}
	return false // ServeContent handles If-Modified-Since when no entity-tag condition is present.
}

func etagListMatches(values []string, current string, strong bool) bool {
	currentOpaque, currentOK := opaqueTag(current)
	for _, line := range values {
		for _, item := range strings.Split(line, ",") {
			item = strings.TrimSpace(item)
			if item == "*" {
				return true
			}
			candidate, ok := opaqueTag(item)
			if !ok || !currentOK || candidate != currentOpaque {
				continue
			}
			if !strong || !strings.HasPrefix(item, "W/") && !strings.HasPrefix(current, "W/") {
				return true
			}
		}
	}
	return false
}

func opaqueTag(tag string) (string, bool) {
	tag = strings.TrimSpace(tag)
	if strings.HasPrefix(tag, "W/") {
		tag = tag[2:]
	}
	if len(tag) < 2 || tag[0] != '"' || tag[len(tag)-1] != '"' || strings.ContainsAny(tag[1:len(tag)-1], "\"\r\n") {
		return "", false
	}
	return tag, true
}
