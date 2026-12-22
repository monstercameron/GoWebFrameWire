//go:build !js || !wasm

package compresshttp

import (
	"compress/gzip"
	"io"
	"net/http"
	"strings"
	"sync"
)

// Encoder is a streaming compressor. It is the interface that Dynamic needs
// from any coding. *gzip.Writer, brotli.Writer from github.com/andybalholm/brotli
// and zstd.Encoder from github.com/klauspost/compress/zstd all satisfy it.
//
// Flush must emit everything written so far, so that a decoder can produce it
// without waiting for Close. Reset must discard all state and direct output to
// the new writer. Dynamic calls Reset(io.Discard) before it pools an encoder,
// and never reuses an encoder after a write, flush or close error.
type Encoder interface {
	io.WriteCloser
	Flush() error
	Reset(io.Writer)
}

// DynamicOption configures Dynamic. Nil options are ignored. An invalid option
// makes every request receive 500 Internal Server Error, as File does.
type DynamicOption func(*dynamicConfig)

// WithEncoder registers a coding with a constructor for its streaming encoder.
// The coding name is matched case-insensitively. Registration order is the
// server's preference when two codings have equal q values. Registered codings
// precede the built-in gzip, unless the caller registers "gzip" itself, in which
// case the caller's constructor replaces the built-in one.
//
// newEncoder is called to build a pooled encoder. Returning nil makes the
// coding unavailable for that request, so the response is sent as identity.
// Names must be header tokens, "identity" and "*" are reserved, and each name
// may be registered once. Otherwise the handler responds 500.
//
// Brotli and zstd need no change to this package. A module that imports them
// can register them like this:
//
//	compresshttp.Dynamic(
//		compresshttp.WithEncoder("br", func() compresshttp.Encoder {
//			return brotli.NewWriterLevel(io.Discard, 5)
//		}),
//		compresshttp.WithEncoder("zstd", func() compresshttp.Encoder {
//			enc, err := zstd.NewWriter(io.Discard)
//			if err != nil {
//				return nil
//			}
//			return enc
//		}),
//	)
func WithEncoder(coding string, newEncoder func() Encoder) DynamicOption {
	return func(cfg *dynamicConfig) {
		name := strings.ToLower(strings.TrimSpace(coding))
		if newEncoder == nil || name == "identity" || name == "*" || !isHeaderToken(name) {
			cfg.invalid = true
			return
		}
		for _, reg := range cfg.encoders {
			if reg.name == name {
				cfg.invalid = true
				return
			}
		}
		cfg.encoders = append(cfg.encoders, codingRegistration{name: name, newEncoder: newEncoder})
	}
}

// WithGzipLevel sets the level of the built-in gzip encoder. It accepts
// gzip.HuffmanOnly (-2) through gzip.BestCompression (9). The default is 5. The
// level has no effect when the caller registers its own "gzip" encoder.
func WithGzipLevel(level int) DynamicOption {
	return func(cfg *dynamicConfig) {
		if level < gzip.HuffmanOnly || level > gzip.BestCompression {
			cfg.invalid = true
			return
		}
		cfg.gzipLevel = level
	}
}

// WithMinBytes sets the smallest body that is compressed. The default is 512.
// A body whose Content-Length is below the minimum, or a body the handler
// finishes below it, is sent as identity. Zero compresses every eligible body.
// A negative value makes the handler respond 500.
func WithMinBytes(n int) DynamicOption {
	return func(cfg *dynamicConfig) {
		if n < 0 {
			cfg.invalid = true
			return
		}
		cfg.minBytes = n
	}
}

// WithMediaTypes replaces the default list of compressible media types. Each
// entry is one of these forms, matched case-insensitively without parameters:
//
//   - "type/subtype", an exact match, such as "text/html"
//   - "type/*", every subtype, such as "text/*"
//   - "*/*", every type
//   - "+suffix", every subtype that ends in the suffix, such as "+json"
//
// The default list is text/*, application/json, application/javascript,
// application/ecmascript, application/x-javascript, application/xml,
// application/wasm, image/svg+xml, +json and +xml. "application/grpc*" is never
// compressed. "text/event-stream" is compressed only when it is listed exactly,
// so "text/*" and "*/*" do not include it. Calling WithMediaTypes with no
// entries disables compression by type. An invalid entry makes the handler
// respond 500.
func WithMediaTypes(types ...string) DynamicOption {
	return func(cfg *dynamicConfig) {
		rules := make([]mediaRule, 0, len(types))
		for _, t := range types {
			rule, ok := parseMediaRule(t)
			if !ok {
				cfg.invalid = true
				return
			}
			rules = append(rules, rule)
		}
		cfg.media = rules
		cfg.mediaSet = true
	}
}

// defaultMediaTypes is the allowlist used when WithMediaTypes is not called.
var defaultMediaTypes = []string{
	"text/*", "application/json", "application/javascript", "application/ecmascript",
	"application/x-javascript", "application/xml", "application/wasm", "image/svg+xml",
	"+json", "+xml",
}

type codingRegistration struct {
	name       string
	newEncoder func() Encoder
}

type dynamicConfig struct {
	encoders  []codingRegistration
	gzipLevel int
	minBytes  int
	media     []mediaRule
	mediaSet  bool
	invalid   bool
}

func newDynamicConfig(opts []DynamicOption) dynamicConfig {
	cfg := dynamicConfig{gzipLevel: 5, minBytes: 512}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	if !cfg.mediaSet {
		for _, t := range defaultMediaTypes {
			rule, _ := parseMediaRule(t)
			cfg.media = append(cfg.media, rule)
		}
	}
	return cfg
}

// mediaRule is one entry of the compressible media type allowlist.
type mediaRule struct {
	typ, sub string // typ "*" with sub "*" matches every type
	suffix   string // non-empty for "+suffix" rules
}

func parseMediaRule(s string) (mediaRule, bool) {
	s = strings.ToLower(strings.TrimSpace(s))
	if s == "*/*" {
		return mediaRule{typ: "*", sub: "*"}, true
	}
	if strings.HasPrefix(s, "+") {
		if !isHeaderToken(s[1:]) {
			return mediaRule{}, false
		}
		return mediaRule{suffix: s}, true
	}
	typ, sub, ok := strings.Cut(s, "/")
	if !ok || !isHeaderToken(typ) || sub != "*" && !isHeaderToken(sub) {
		return mediaRule{}, false
	}
	return mediaRule{typ: typ, sub: sub}, true
}

func (r mediaRule) matches(typ, sub string) bool {
	switch {
	case r.suffix != "":
		return strings.HasSuffix(sub, r.suffix)
	case r.typ == "*":
		return true
	case r.sub == "*":
		return r.typ == typ
	default:
		return r.typ == typ && r.sub == sub
	}
}

// dynamicCoding is one negotiable coding with its encoder pool.
type dynamicCoding struct {
	name string
	pool sync.Pool
}

// acquire returns a pooled encoder that writes to w, or nil when the
// constructor declined to build one.
func (c *dynamicCoding) acquire(w io.Writer) Encoder {
	enc, _ := c.pool.Get().(Encoder)
	if enc == nil {
		return nil
	}
	enc.Reset(w)
	return enc
}

// release returns an encoder that completed Close. Reset(io.Discard) drops the
// reference to the response before the encoder is pooled.
func (c *dynamicCoding) release(enc Encoder) {
	enc.Reset(io.Discard)
	c.pool.Put(enc)
}

// dynamicPolicy is immutable after construction and shared by every request
// that one Dynamic call serves.
type dynamicPolicy struct {
	codings     []*dynamicCoding // server preference order
	minBytes    int
	media       []mediaRule
	eventStream bool // text/event-stream is listed exactly
}

func newDynamicPolicy(cfg dynamicConfig) *dynamicPolicy {
	regs := cfg.encoders
	hasGzip := false
	for _, reg := range regs {
		hasGzip = hasGzip || reg.name == "gzip"
	}
	if !hasGzip {
		level := cfg.gzipLevel
		regs = append(regs, codingRegistration{name: "gzip", newEncoder: func() Encoder {
			zw, err := gzip.NewWriterLevel(io.Discard, level)
			if err != nil {
				return nil
			}
			return zw
		}})
	}
	p := &dynamicPolicy{minBytes: cfg.minBytes, media: cfg.media}
	for _, reg := range regs {
		c := &dynamicCoding{name: reg.name}
		newEncoder := reg.newEncoder
		c.pool.New = func() any {
			if enc := newEncoder(); enc != nil {
				return enc
			}
			return nil
		}
		p.codings = append(p.codings, c)
	}
	for _, rule := range cfg.media {
		if rule.typ == "text" && rule.sub == "event-stream" {
			p.eventStream = true
		}
	}
	return p
}

// compressible reports whether a response Content-Type may be encoded.
func (p *dynamicPolicy) compressible(contentType string) bool {
	typ, sub, ok := strings.Cut(mediaRangeKey(contentType), "/")
	if !ok || typ == "" || sub == "" {
		return false
	}
	if typ == "application" && strings.HasPrefix(sub, "grpc") {
		return false
	}
	if typ == "text" && sub == "event-stream" {
		return p.eventStream
	}
	for _, rule := range p.media {
		if rule.matches(typ, sub) {
			return true
		}
	}
	return false
}

// chooseCoding returns the coding for r, or nil for identity. Selection uses
// the RFC 9110 Accept-Encoding parser. Identity is chosen when no registered
// coding has q above zero, or when identity has a strictly higher q. Ties favour
// the coding. Nothing acceptable means identity, never 406.
func (p *dynamicPolicy) chooseCoding(r *http.Request) *dynamicCoding {
	if dynamicBypass(r) {
		return nil
	}
	q := parseAcceptEncoding(r.Header.Values("Accept-Encoding"))
	var best *dynamicCoding
	bestQ := 0
	for _, c := range p.codings {
		if v := q.coding(c.name); v > bestQ {
			best, bestQ = c, v
		}
	}
	if best == nil || q.identity() > bestQ {
		return nil
	}
	return best
}

// dynamicBypass reports request conditions under which Dynamic never encodes.
func dynamicBypass(r *http.Request) bool {
	return r.Method == http.MethodHead ||
		len(r.Header.Values("Range")) > 0 ||
		isExcludedRequest(r) ||
		noTransform(r.Header.Values("Cache-Control"))
}

// Dynamic returns middleware that compresses dynamic responses with the
// coding that the client accepts best. It uses only the standard library by
// default, and registers other codings through WithEncoder. Encoders are pooled
// per coding and sized from the streaming contract of Encoder.
//
// Eligibility is decided per response. A response is encoded only when all of
// these hold:
//
//   - The request is not HEAD, has no Range header, is not CONNECT or an
//     upgrade, is not application/grpc, does not carry Cache-Control:
//     no-transform, and does not accept text/event-stream.
//   - The status allows a body and is not 206. The status is not 1xx, 204, 205
//     or 304.
//   - The Content-Type is compressible under WithMediaTypes.
//   - The response has no Content-Encoding and no Content-Range, and does not
//     carry Cache-Control: no-transform.
//   - The body is at least the minimum size. A known Content-Length is compared
//     first. Otherwise a body that the handler finishes below the minimum is
//     sent as identity, and so is one whose Flush has not been called.
//
// Encoded responses set Content-Encoding and Vary: Accept-Encoding. They drop
// Content-Length and Accept-Ranges. A strong ETag becomes weak. Compressible
// identity responses also carry Vary: Accept-Encoding, and so does every 304.
// Nothing is ever answered with 406. A request whose codings are all refused is
// served as identity.
//
// Content-Type is sniffed from the first body write with http.DetectContentType,
// exactly as net/http does, before the encoding decision. A handler's Flush
// commits the response at once and flushes both the encoder and the connection.
// A Flush before any body with no Content-Type sends identity, because no bytes
// are available to sniff.
//
// Conditional requests: net/http and most handlers compare If-None-Match
// weakly, so a weakened tag still produces 304. A handler that compares tags
// exactly will not match a client that echoes W/"..." back, and will send 200.
// Handlers that need exact comparison should use a weak comparison instead.
//
// Trailers, 1xx responses and http.ResponseController work as documented on
// the response writer. A 103 Early Hints is passed through at once. A panic or
// http.ErrAbortHandler from the handler is never followed by an end-of-stream.
// The response is aborted instead, so a truncated body is not made to look
// complete.
//
// BREACH: compressed size reveals information about the content. An attacker
// who can inject text into a compressed response that also contains a secret,
// such as a CSRF token, can recover that secret one byte at a time. Do not mix
// secrets and attacker-controlled input in a compressed response. Responses that
// do must carry Cache-Control: no-transform, or be served outside Dynamic.
//
// A nil or invalid option, a nil next handler, or an invalid coding registration
// makes the handler respond 500 without calling next.
func Dynamic(opts ...DynamicOption) func(http.Handler) http.Handler {
	cfg := newDynamicConfig(opts)
	if cfg.invalid {
		return func(http.Handler) http.Handler { return invalidDynamic }
	}
	policy := newDynamicPolicy(cfg)
	return func(next http.Handler) http.Handler {
		if next == nil {
			return invalidDynamic
		}
		return &dynamicHandler{next: next, policy: policy}
	}
}

var invalidDynamic = http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
	http.Error(w, "invalid compresshttp dynamic configuration", http.StatusInternalServerError)
})

// dynamicHandler wraps one next handler. It is safe for concurrent use, since
// each request gets its own writer.
type dynamicHandler struct {
	next   http.Handler
	policy *dynamicPolicy
}

func (h *dynamicHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	dw := &dynamicWriter{w: w, policy: h.policy, coding: h.policy.chooseCoding(r)}
	completed := false
	defer func() {
		if !completed {
			dw.abort()
		}
	}()
	h.next.ServeHTTP(dw, r)
	completed = true
	dw.finish()
}
