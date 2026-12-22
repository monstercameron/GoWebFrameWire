//go:build !js || !wasm

package compresshttp

import (
	"bufio"
	"errors"
	"io"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"
)

type dynamicMode int

const (
	// modeUndecided buffers at most minBytes until the encoding choice is known.
	modeUndecided dynamicMode = iota
	// modeIdentity writes the handler's bytes unchanged.
	modeIdentity
	// modeEncoded writes the handler's bytes through the encoder.
	modeEncoded
	// modeFailed rejects further body writes. Any encoded stream that was
	// started must be aborted rather than ended.
	modeFailed
)

var (
	errDynamicFailed   = errors.New("compresshttp: response stream failed")
	errDynamicHijacked = errors.New("compresshttp: response was hijacked")
	errDynamicNoHijack = errors.New("compresshttp: response cannot be hijacked after encoding started")
	errDynamicView     = errors.New("compresshttp: body writes must go through the response writer, not Unwrap")
)

// dynamicWriter is the ResponseWriter that the wrapped handler sees. Its header
// map is the underlying writer's, so header edits apply to the real response.
//
// Calls to Header, WriteHeader and the body path run on one goroutine, as
// net/http requires. The writer has no internal locks.
type dynamicWriter struct {
	w      http.ResponseWriter
	policy *dynamicPolicy
	coding *dynamicCoding // nil selects identity
	status int            // 0 means 200 until the handler sets one
	// sniffed records that Content-Type sniffing ran on the first body write.
	sniffed    bool
	pending    []byte
	mode       dynamicMode
	enc        Encoder
	encStarted bool
	err        error
}

// Header returns the underlying response header map.
func (dw *dynamicWriter) Header() http.Header {
	return dw.w.Header()
}

// WriteHeader records the status. Informational responses except 101 pass
// through at once. The final header is sent only when the encoding choice is
// known, so headers cannot disagree with the body.
func (dw *dynamicWriter) WriteHeader(code int) {
	if code >= 100 && code < 200 && code != http.StatusSwitchingProtocols {
		dw.w.WriteHeader(code)
		return
	}
	if code < 100 || code > 999 {
		dw.w.WriteHeader(code) // net/http reports the invalid code
		return
	}
	if dw.mode != modeUndecided {
		dw.w.WriteHeader(code) // already committed: net/http logs the superfluous call
		return
	}
	if dw.status == 0 {
		dw.status = code
	}
	// A second call before commit is superfluous. It is dropped, not forwarded,
	// because forwarding would send the header before the encoding choice.
}

// Write sends body bytes through the committed representation, or buffers
// them until the choice is made.
func (dw *dynamicWriter) Write(p []byte) (int, error) {
	if dw.mode == modeFailed {
		return 0, dw.err
	}
	if dw.mode == modeUndecided {
		if !dw.sniffed && len(p) > 0 {
			dw.sniffed = true
			h := dw.w.Header()
			if h.Get("Content-Type") == "" && bodyAllowed(dw.code()) {
				h.Set("Content-Type", http.DetectContentType(p))
			}
		}
		if dw.coding == nil {
			if err := dw.commitIdentity(); err != nil {
				return 0, err
			}
		} else {
			dw.pending = append(dw.pending, p...)
			return len(p), dw.decide(false, false)
		}
	}
	if dw.mode == modeEncoded {
		n, err := dw.enc.Write(p)
		if err != nil {
			dw.fail()
		}
		return n, err
	}
	return dw.w.Write(p)
}

// ReadFrom keeps the underlying io.ReaderFrom path, such as sendfile, for
// identity responses. It reads only enough to choose the representation first.
func (dw *dynamicWriter) ReadFrom(r io.Reader) (int64, error) {
	var n int64
	if dw.mode == modeUndecided {
		// 512 bytes is what http.DetectContentType examines.
		first, err := io.CopyN(bodyWriter{dw}, r, int64(max(dw.policy.minBytes, 512)))
		n = first
		if err == io.EOF {
			return n, nil
		}
		if err != nil {
			return n, err
		}
	}
	if dw.mode == modeIdentity {
		rest, err := io.Copy(dw.w, r)
		return n + rest, err
	}
	rest, err := io.Copy(bodyWriter{dw}, r)
	return n + rest, err
}

// bodyWriter hides ReadFrom so that io.Copy uses Write.
type bodyWriter struct{ io.Writer }

// Flush commits the response now, flushes the encoder if there is one, and
// flushes the connection. It is the http.Flusher method. Use FlushError to
// observe failures.
func (dw *dynamicWriter) Flush() {
	_ = dw.FlushError()
}

// FlushError is the method that http.ResponseController prefers over Flush. It
// returns the error from flushing the encoder or the connection.
func (dw *dynamicWriter) FlushError() error {
	if dw.mode == modeUndecided {
		if err := dw.decide(false, true); err != nil {
			return err
		}
	}
	switch dw.mode {
	case modeFailed:
		return dw.err
	case modeEncoded:
		if err := dw.enc.Flush(); err != nil {
			dw.fail()
			return err
		}
	}
	return http.NewResponseController(dw.w).Flush()
}

// Hijack hands the connection to the caller. It is refused once an encoded
// stream has started, or while body bytes are still buffered, since the caller
// would then see a stream that could not be completed.
func (dw *dynamicWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	switch {
	case dw.mode == modeFailed:
		return nil, nil, dw.err
	case dw.mode == modeEncoded || len(dw.pending) > 0:
		return nil, nil, errDynamicNoHijack
	}
	conn, rw, err := http.NewResponseController(dw.w).Hijack()
	if err != nil {
		return nil, nil, err
	}
	dw.mode = modeFailed
	dw.err = errDynamicHijacked
	dw.pending = nil
	return conn, rw, nil
}

// SetWriteDeadline sets the deadline on the underlying connection.
func (dw *dynamicWriter) SetWriteDeadline(t time.Time) error {
	return http.NewResponseController(dw.w).SetWriteDeadline(t)
}

// SetReadDeadline sets the deadline on the underlying connection.
func (dw *dynamicWriter) SetReadDeadline(t time.Time) error {
	return http.NewResponseController(dw.w).SetReadDeadline(t)
}

// EnableFullDuplex is forwarded to the underlying writer.
func (dw *dynamicWriter) EnableFullDuplex() error {
	return http.NewResponseController(dw.w).EnableFullDuplex()
}

// Unwrap lets http.ResponseController reach the connection controls. It
// returns a view that can read and set headers, set the status, use the
// deadline and hijack methods, and refuse body writes. Its Write always fails,
// so a handler cannot bypass the encoder or corrupt an encoded stream through
// Unwrap.
func (dw *dynamicWriter) Unwrap() http.ResponseWriter {
	return dynamicView{dw: dw}
}

// dynamicView is the restricted writer that Unwrap returns.
type dynamicView struct {
	dw *dynamicWriter
}

func (v dynamicView) Header() http.Header       { return v.dw.Header() }
func (v dynamicView) WriteHeader(code int)      { v.dw.WriteHeader(code) }
func (v dynamicView) Write([]byte) (int, error) { return 0, errDynamicView }
func (v dynamicView) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	return v.dw.Hijack()
}
func (v dynamicView) SetWriteDeadline(t time.Time) error { return v.dw.SetWriteDeadline(t) }
func (v dynamicView) SetReadDeadline(t time.Time) error  { return v.dw.SetReadDeadline(t) }
func (v dynamicView) EnableFullDuplex() error            { return v.dw.EnableFullDuplex() }

// decide commits the response when the choice is known. While the body is
// still below the minimum and the handler is neither done nor flushing, it
// returns with the response still undecided.
func (dw *dynamicWriter) decide(final, flush bool) error {
	h := dw.w.Header()
	ct := h.Get("Content-Type")
	if dw.coding == nil || !dw.encodable(h, ct) {
		return dw.commitIdentity()
	}
	if n, ok := knownLength(h); ok && n < int64(dw.policy.minBytes) {
		return dw.commitIdentity()
	}
	if final && len(dw.pending) < dw.policy.minBytes {
		return dw.commitIdentity()
	}
	if !final && !flush && len(dw.pending) < dw.policy.minBytes {
		return nil
	}
	return dw.commitEncoded()
}

// encodable reports the per-response conditions that rule out encoding.
func (dw *dynamicWriter) encodable(h http.Header, ct string) bool {
	code := dw.code()
	if !bodyAllowed(code) || code == http.StatusPartialContent {
		return false
	}
	return dw.policy.compressible(ct) &&
		h.Get("Content-Encoding") == "" &&
		h.Get("Content-Range") == "" &&
		!noTransform(h.Values("Cache-Control"))
}

// addVaryHeader adds Vary: Accept-Encoding when the response may be encoded
// and for every 304. It runs on every commit, so identity responses carry it
// too.
func (dw *dynamicWriter) addVaryHeader() {
	h := dw.w.Header()
	if dw.policy.compressible(h.Get("Content-Type")) || dw.code() == http.StatusNotModified {
		addVary(h, "Accept-Encoding")
	}
}

// commitIdentity sends the final header and any buffered bytes unchanged.
func (dw *dynamicWriter) commitIdentity() error {
	dw.addVaryHeader()
	dw.mode = modeIdentity
	dw.w.WriteHeader(dw.code())
	pending := dw.pending
	dw.pending = nil
	if len(pending) == 0 {
		return nil
	}
	_, err := dw.w.Write(pending)
	return err
}

// commitEncoded sends the encoded header, then the buffered bytes through a
// pooled encoder. If no encoder can be built, it falls back to identity.
func (dw *dynamicWriter) commitEncoded() error {
	enc := dw.coding.acquire(dw.w)
	if enc == nil {
		return dw.commitIdentity()
	}
	dw.addVaryHeader()
	h := dw.w.Header()
	h.Set("Content-Encoding", dw.coding.name)
	h.Del("Content-Length")
	h.Del("Accept-Ranges")
	if etag := h.Get("ETag"); etag != "" && !strings.HasPrefix(etag, "W/") {
		h.Set("ETag", "W/"+etag)
	}
	dw.w.WriteHeader(dw.code())
	dw.enc = enc
	dw.mode = modeEncoded
	dw.encStarted = true
	pending := dw.pending
	dw.pending = nil
	if len(pending) == 0 {
		return nil
	}
	if _, err := enc.Write(pending); err != nil {
		dw.fail()
		return err
	}
	return nil
}

// fail stops the body stream and drops the encoder. A dropped encoder is never
// closed or pooled.
func (dw *dynamicWriter) fail() {
	dw.mode = modeFailed
	dw.err = errDynamicFailed
	dw.enc = nil
}

// finish runs after the handler returns normally. It closes the encoder and
// returns it to the pool. If the encoded stream failed, it aborts the response
// so that the client sees an error rather than a truncated body.
func (dw *dynamicWriter) finish() {
	if dw.mode == modeUndecided {
		// decide with final=true always commits. Any write error is returned
		// by the failing write and is reflected in the mode checked below.
		_ = dw.decide(true, false)
	}
	switch dw.mode {
	case modeEncoded:
		enc := dw.enc
		dw.enc = nil
		if err := enc.Close(); err != nil {
			// The encoder is dropped, never pooled. The stream has no
			// end-of-stream marker, so the response must be aborted.
			panic(http.ErrAbortHandler)
		}
		dw.coding.release(enc)
	case modeFailed:
		if dw.encStarted {
			panic(http.ErrAbortHandler)
		}
	}
}

// abort runs when the handler panics or calls runtime.Goexit. The encoder is
// dropped without Close, so no end-of-stream marker is ever written.
func (dw *dynamicWriter) abort() {
	if dw.mode == modeEncoded {
		dw.enc = nil
	}
	if dw.mode == modeUndecided || dw.mode == modeEncoded {
		dw.mode = modeFailed
		dw.err = errDynamicFailed
	}
}

// code returns the effective status, which is 200 until the handler sets one.
func (dw *dynamicWriter) code() int {
	if dw.status == 0 {
		return http.StatusOK
	}
	return dw.status
}

// bodyAllowed reports whether net/http permits a body for the status.
func bodyAllowed(code int) bool {
	return !(code >= 100 && code < 200 || code == http.StatusNoContent ||
		code == http.StatusResetContent || code == http.StatusNotModified)
}

// knownLength returns the declared Content-Length, if it is valid.
func knownLength(h http.Header) (int64, bool) {
	n, err := strconv.ParseInt(h.Get("Content-Length"), 10, 64)
	return n, err == nil && n >= 0
}
