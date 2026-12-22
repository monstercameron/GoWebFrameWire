//go:build !js || !wasm

package compresshttp

import (
	"crypto/sha256"
	"encoding/hex"
	"io"
	"io/fs"
	"mime"
	"net/http"
	"path"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// FileOption configures the handler returned by File. Nil options are ignored.
// An option given an invalid value makes every request to that handler receive
// 500 Internal Server Error. Invalid values are never replaced by defaults.
type FileOption func(*fileConfig)

// WithStatus sets the status code for the file body. The default is 200, which
// enables ETag, Last-Modified, conditional requests, Range requests and
// Accept-Ranges. Any other status, such as 404 for a prerendered error page,
// sends the whole selected representation with that status. Conditional and
// Range headers are ignored in that case, so the response can never become 304,
// 412 or 206. It carries no ETag, Last-Modified or Accept-Ranges header.
// Encoding negotiation still applies, and HEAD sends no body.
//
// The valid codes are 200 through 599, excluding 204, 205, 304 and 206. Those
// are bodyless or range-only statuses that this handler cannot produce
// correctly. An invalid code makes the handler respond 500.
func WithStatus(code int) FileOption {
	return func(cfg *fileConfig) {
		if code < http.StatusOK || code > 599 || code == http.StatusNoContent ||
			code == http.StatusResetContent || code == http.StatusPartialContent ||
			code == http.StatusNotModified {
			cfg.invalid = true
			return
		}
		cfg.status = code
	}
}

// WithCacheControl sets the Cache-Control header for successful file responses:
// 200, 206 and 304, and the body of a WithStatus response. Errors that File
// generates (404, 405, 406, 500, and 412 or 416) never receive it, so they
// are not made cacheable. An empty policy is ignored. A policy containing a
// carriage return or line feed makes the handler respond 500.
func WithCacheControl(policy string) FileOption {
	return func(cfg *fileConfig) {
		value := strings.TrimSpace(policy)
		if strings.ContainsAny(value, "\r\n") {
			cfg.invalid = true
			return
		}
		if value != "" {
			cfg.cacheControl = value
		}
	}
}

// WithVary adds response header fields to Vary, after Accept-Encoding and
// Accept (when alternates are configured). Duplicates are skipped and names
// are compared case-insensitively. Each field must be a header field token,
// and "*" is rejected because it prevents any cache from reusing the response.
// Repeated calls accumulate. Invalid fields make the handler respond 500.
func WithVary(fields ...string) FileOption {
	return func(cfg *fileConfig) {
		for _, field := range fields {
			if field == "*" || !isHeaderToken(field) {
				cfg.invalid = true
				return
			}
		}
		cfg.vary = append(cfg.vary, fields...)
	}
}

// WithContentType overrides the Content-Type of the base file, which is
// otherwise derived from its extension. Alternates always use their own media
// type. The value must parse with mime.ParseMediaType. An empty value is
// ignored, and an invalid one makes the handler respond 500.
func WithContentType(mediaType string) FileOption {
	return func(cfg *fileConfig) {
		value := strings.TrimSpace(mediaType)
		if value == "" {
			return
		}
		if _, ok := concreteMediaType(value); !ok {
			cfg.invalid = true
			return
		}
		cfg.contentType = value
	}
}

// WithAlternate serves the file name to clients whose Accept header explicitly
// lists mediaType with a quality above zero. For example:
//
//	File(fsys, "x.jpg", WithAlternate("image/avif", "x.avif"), WithAlternate("image/webp", "x.webp"))
//
// The base name passed to File is the fallback. Its media type comes from its
// extension or WithContentType. Negotiation has these rules:
//
//   - Only exact type/subtype entries count. Wildcards such as "image/*" and
//     "*/*" are not explicit. An entry with q=0 excludes its type.
//   - The alternate with the highest q wins. Ties go to option order.
//   - The fallback wins only when the client gives its type a strictly higher q
//     than the best alternate. A tie goes to the alternate.
//   - Alternates whose file is missing are skipped, and so are alternates that
//     no acceptable coding can serve. The fallback is always tried last, even
//     when the client lists its type with q=0.
//
// Each representation has its own Content-Type and ETag, and precompressed
// siblings, ranges and conditional requests apply to the chosen one. The
// response carries Vary: Accept, including 304 and error responses. Media
// types must have no parameters and no wildcards. Names are checked with
// fs.ValidPath. Invalid or duplicate alternates make the handler respond 500.
func WithAlternate(mediaType, name string) FileOption {
	return func(cfg *fileConfig) {
		mt, ok := alternateMediaType(mediaType)
		if !ok || !fs.ValidPath(name) || name == "." {
			cfg.invalid = true
			return
		}
		for _, alt := range cfg.alternates {
			if alt.mediaType == mt {
				cfg.invalid = true
				return
			}
		}
		cfg.alternates = append(cfg.alternates, alternate{mediaType: mt, name: name})
	}
}

type alternate struct {
	mediaType string
	name      string
}

type fileConfig struct {
	status       int
	cacheControl string
	vary         []string
	contentType  string
	alternates   []alternate
	invalid      bool
}

// representation is one file that File may serve for a request.
type representation struct {
	name      string
	mediaType string
}

// File returns a handler for one public file and its optional precompressed
// siblings (name + ".gz", ".br" or ".zst"). The fs.FS must contain public,
// non-sensitive files. Variants are selected per request and their byte
// lengths, validators and ranges apply to the selected representation. Options
// control the status, cache policy, extra Vary fields, content type and
// alternate media types. Do not mount the handler on application, streaming,
// upgraded or gRPC routes.
//
// The ETag is a strong validator computed from the bytes of the selected
// representation and its coding and media type. It is hashed once per
// representation and reused while the file's size and ModTime are unchanged.
// A zero ModTime means unknown: no Last-Modified header is sent, and
// If-Modified-Since and If-Unmodified-Since are ignored.
//
// The handler supports GET and HEAD. Unsupported methods receive 405. A
// missing representation or a request that rejects every available coding
// receives 404 or 406 respectively. A file that does not implement io.Seeker
// receives 500.
func File(fsys fs.FS, name string, opts ...FileOption) http.Handler {
	if fsys == nil || !fs.ValidPath(name) || name == "." {
		return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			http.NotFound(w, nil)
		})
	}
	cfg := newFileConfig(opts)
	if cfg.invalid {
		return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			http.Error(w, "invalid compresshttp file configuration", http.StatusInternalServerError)
		})
	}
	fallback := representation{name: name, mediaType: cfg.contentType}
	if fallback.mediaType == "" {
		fallback.mediaType = mime.TypeByExtension(path.Ext(name))
	}
	return &fileHandler{
		fsys:     fsys,
		cfg:      cfg,
		fallback: fallback,
		cache:    &etagCache{entries: make(map[string]etagEntry)},
	}
}

func newFileConfig(opts []FileOption) fileConfig {
	cfg := fileConfig{status: http.StatusOK}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	return cfg
}

// fileHandler is safe for concurrent use. Its only mutable state is the cache,
// which is guarded by its own mutex.
type fileHandler struct {
	fsys     fs.FS
	cfg      fileConfig
	fallback representation
	cache    *etagCache
}

func (h *fileHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		w.Header().Set("Allow", "GET, HEAD")
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if isExcludedRequest(r) {
		http.NotFound(w, r)
		return
	}

	header := w.Header()
	addVary(header, "Accept-Encoding")
	if len(h.cfg.alternates) > 0 {
		addVary(header, "Accept")
	}
	for _, field := range h.cfg.vary {
		addVary(header, field)
	}
	reps := h.negotiate(parseAccept(r.Header.Values("Accept")))
	sel, rep, ok := selectRepresentation(h.fsys, reps, r.Header.Values("Accept-Encoding"),
		noTransform(r.Header.Values("Cache-Control")))
	if !ok {
		if anyRepresentation(h.fsys, reps) {
			http.Error(w, "no acceptable representation", http.StatusNotAcceptable)
			return
		}
		http.NotFound(w, r)
		return
	}
	defer sel.file.Close()

	seeker, ok := sel.file.(io.ReadSeeker)
	if !ok {
		http.Error(w, "file is not seekable", http.StatusInternalServerError)
		return
	}
	if h.cfg.status != http.StatusOK {
		h.serveStatus(w, r, sel, rep, seeker)
		return
	}
	h.serveValidated(w, r, sel, rep, seeker)
}

// negotiate orders the representations to try. An alternate whose explicit q
// is at least the fallback's comes before the fallback, and one with a lower q
// comes after it. Ties keep option order. The fallback is always included.
func (h *fileHandler) negotiate(accept acceptMedia) []representation {
	fallbackQ := accept.quality(h.fallback.mediaType)
	type ranked struct {
		rep representation
		q   int
	}
	var alts []ranked
	for _, alt := range h.cfg.alternates {
		if q := accept.quality(alt.mediaType); q > 0 {
			alts = append(alts, ranked{representation{name: alt.name, mediaType: alt.mediaType}, q})
		}
	}
	sort.SliceStable(alts, func(i, j int) bool { return alts[i].q > alts[j].q })

	reps := make([]representation, 0, len(alts)+1)
	fallbackPlaced := false
	for _, alt := range alts {
		if !fallbackPlaced && alt.q < fallbackQ {
			reps = append(reps, h.fallback)
			fallbackPlaced = true
		}
		reps = append(reps, alt.rep)
	}
	if !fallbackPlaced {
		reps = append(reps, h.fallback)
	}
	return reps
}

// selectRepresentation returns the first candidate in reps that has an
// acceptable coding and exists.
func selectRepresentation(fsys fs.FS, reps []representation, values []string, bypass bool) (selection, representation, bool) {
	for _, rep := range reps {
		if sel, ok := selectFile(fsys, rep.name, values, bypass); ok {
			return sel, rep, true
		}
	}
	return selection{}, representation{}, false
}

// serveStatus sends the whole representation with the configured non-200
// status. The status is committed as written, so a failed copy, usually a
// disconnected client, cannot be reported.
func (h *fileHandler) serveStatus(w http.ResponseWriter, r *http.Request, sel selection, rep representation, seeker io.ReadSeeker) {
	header := w.Header()
	setRepresentationHeaders(header, sel.coding, rep.mediaType)
	header.Set("Content-Length", strconv.FormatInt(sel.info.Size(), 10))
	if h.cfg.cacheControl != "" {
		header.Set("Cache-Control", h.cfg.cacheControl)
	}
	w.WriteHeader(h.cfg.status)
	if r.Method == http.MethodHead {
		return
	}
	_, _ = io.Copy(w, seeker)
}

// serveValidated handles the 200 path, including conditionals and ranges.
func (h *fileHandler) serveValidated(w http.ResponseWriter, r *http.Request, sel selection, rep representation, seeker io.ReadSeeker) {
	etag, err := h.cache.tag(sel.path+"\x00"+rep.mediaType, seeker, sel.info, sel.coding, rep.mediaType)
	if err != nil {
		http.Error(w, "unable to read file", http.StatusInternalServerError)
		return
	}
	header := w.Header()
	setRepresentationHeaders(header, sel.coding, rep.mediaType)
	header.Set("ETag", etag)
	modTime := sel.info.ModTime()
	if !modTime.IsZero() {
		header.Set("Last-Modified", modTime.UTC().Format(http.TimeFormat))
	}
	header.Set("Content-Length", strconv.FormatInt(sel.info.Size(), 10))
	if preconditionFailed(r, etag, modTime) {
		header.Del("Content-Length")
		w.WriteHeader(http.StatusPreconditionFailed)
		return
	}
	if notModified(r, etag) {
		if h.cfg.cacheControl != "" {
			header.Set("Cache-Control", h.cfg.cacheControl)
		}
		w.WriteHeader(http.StatusNotModified)
		return
	}
	// ServeContent writes 200, 206 and error statuses. The policy writer adds
	// Cache-Control only to the cacheable ones.
	pw := &policyWriter{ResponseWriter: w, cacheControl: h.cfg.cacheControl}
	http.ServeContent(pw, r, rep.name, modTime, seeker)
}

func setRepresentationHeaders(header http.Header, coding, mediaType string) {
	if coding != "" {
		header.Set("Content-Encoding", coding)
	}
	if mediaType != "" {
		header.Set("Content-Type", mediaType)
	}
}

// policyWriter adds the Cache-Control policy when the first status is 200, 206
// or 304. It delegates everything else, including Unwrap for
// http.ResponseController.
type policyWriter struct {
	http.ResponseWriter
	cacheControl string
	committed    bool
}

func (w *policyWriter) WriteHeader(code int) {
	if !w.committed {
		w.committed = true
		if w.cacheControl != "" && (code == http.StatusOK || code == http.StatusPartialContent || code == http.StatusNotModified) {
			w.Header().Set("Cache-Control", w.cacheControl)
		}
	}
	w.ResponseWriter.WriteHeader(code)
}

func (w *policyWriter) Write(b []byte) (int, error) {
	if !w.committed {
		w.WriteHeader(http.StatusOK)
	}
	return w.ResponseWriter.Write(b)
}

// ReadFrom keeps the underlying io.ReaderFrom path, such as sendfile.
func (w *policyWriter) ReadFrom(r io.Reader) (int64, error) {
	if !w.committed {
		w.WriteHeader(http.StatusOK)
	}
	return io.Copy(w.ResponseWriter, r)
}

func (w *policyWriter) Unwrap() http.ResponseWriter {
	return w.ResponseWriter
}

// etagCache memoizes content tags per representation. An entry is reused only
// while the file's size and ModTime match those it was computed from. The mutex
// is never held while hashing, so one representation cannot block another.
// Two concurrent first requests may both hash; the results are identical.
type etagCache struct {
	mu      sync.Mutex
	entries map[string]etagEntry
}

type etagEntry struct {
	size    int64
	modTime time.Time
	etag    string
}

func (c *etagCache) tag(key string, seeker io.ReadSeeker, info fs.FileInfo, coding, mediaType string) (string, error) {
	size, modTime := info.Size(), info.ModTime()
	c.mu.Lock()
	entry, ok := c.entries[key]
	c.mu.Unlock()
	if ok && entry.size == size && entry.modTime.Equal(modTime) {
		return entry.etag, nil
	}
	etag, err := hashRepresentation(seeker, coding, mediaType)
	if err != nil {
		return "", err
	}
	c.mu.Lock()
	c.entries[key] = etagEntry{size: size, modTime: modTime, etag: etag}
	c.mu.Unlock()
	return etag, nil
}

// hashRepresentation returns a strong ETag over the coding, the media type and
// the file bytes. It rewinds the file before and after reading, so the caller
// can serve it from the start.
func hashRepresentation(f io.ReadSeeker, coding, mediaType string) (string, error) {
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		return "", err
	}
	h := sha256.New()
	// hash.Hash writes never fail, so their results are discarded.
	_, _ = io.WriteString(h, coding+"\x00"+mediaType+"\x00")
	if _, err := io.Copy(h, f); err != nil {
		return "", err
	}
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		return "", err
	}
	return `"` + hex.EncodeToString(h.Sum(nil)) + `"`, nil
}

// alternateMediaType validates an alternate's media type and returns its
// lowercase form. Parameters are rejected.
func alternateMediaType(s string) (string, bool) {
	mt, ok := concreteMediaType(s)
	if !ok {
		return "", false
	}
	if _, params, err := mime.ParseMediaType(s); err != nil || len(params) > 0 {
		return "", false
	}
	return mt, true
}

// concreteMediaType parses a type/subtype with no wildcard and returns it in
// lowercase. The check is stricter than mime.ParseMediaType, which accepts a
// bare type such as "image".
func concreteMediaType(s string) (string, bool) {
	mt, _, err := mime.ParseMediaType(s)
	if err != nil {
		return "", false
	}
	typ, sub, ok := strings.Cut(mt, "/")
	if !ok || typ == "" || sub == "" || strings.ContainsAny(mt, "*") {
		return "", false
	}
	return mt, true
}

// isHeaderToken reports whether s is a non-empty RFC 9110 token.
func isHeaderToken(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case 'a' <= c && c <= 'z', 'A' <= c && c <= 'Z', '0' <= c && c <= '9':
		case strings.IndexByte("!#$%&'*+-.^_`|~", c) >= 0:
		default:
			return false
		}
	}
	return true
}
