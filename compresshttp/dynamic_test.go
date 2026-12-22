//go:build !js || !wasm

package compresshttp

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"net/textproto"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/fstest"
	"time"
)

// dynText is comfortably above the default 512-byte minimum.
var dynText = strings.Repeat("the quick brown fox jumps over the lazy dog. ", 40)

func ae(value string) http.Header {
	return http.Header{"Accept-Encoding": {value}}
}

func gunzipString(t *testing.T, r io.Reader) string {
	t.Helper()
	zr, err := gzip.NewReader(r)
	if err != nil {
		t.Fatalf("gzip header: %v", err)
	}
	b, err := io.ReadAll(zr)
	if err != nil {
		t.Fatalf("gzip body: %v", err)
	}
	return string(b)
}

type dynRow struct {
	name          string
	opts          []DynamicOption
	method        string
	reqHeader     http.Header // defaults to Accept-Encoding: gzip
	respHeader    http.Header
	body          string
	contentLength bool // set Content-Length to len(body)
	status        int
	flush         bool
	wantCode      int    // defaults to 200
	wantEnc       string // Content-Encoding, "" for identity
	wantVary      bool
	wantETag      string
	wantType      string
}

func TestDynamicNegotiationAndHeaders(t *testing.T) {
	ct := http.Header{"Content-Type": {"text/html; charset=utf-8"}}
	with := func(h http.Header, kv ...string) http.Header {
		out := http.Header{}
		for k, v := range h {
			out[k] = append([]string(nil), v...)
		}
		for i := 0; i+1 < len(kv); i += 2 {
			out.Set(kv[i], kv[i+1])
		}
		return out
	}
	tests := []dynRow{
		{name: "gzip for large text", respHeader: ct, body: dynText, wantEnc: "gzip", wantVary: true},
		{name: "star selects gzip", reqHeader: ae("*"), respHeader: ct, body: dynText, wantEnc: "gzip", wantVary: true},
		{name: "q zero refuses gzip", reqHeader: ae("gzip;q=0"), respHeader: ct, body: dynText, wantVary: true},
		{name: "identity only", reqHeader: ae("identity"), respHeader: ct, body: dynText, wantVary: true},
		{name: "identity outranks gzip", reqHeader: ae("gzip;q=0.5, identity"), respHeader: ct, body: dynText, wantVary: true},
		{name: "unregistered br is never 406", reqHeader: ae("br"), respHeader: ct, body: dynText, wantVary: true},
		{name: "no Accept-Encoding sends identity with Vary", reqHeader: http.Header{}, respHeader: ct, body: dynText, wantVary: true},
		{name: "small body is identity with Vary", respHeader: ct, body: "short body", wantVary: true},
		{name: "min zero compresses small body", opts: []DynamicOption{WithMinBytes(0)}, respHeader: ct, body: "short body", wantEnc: "gzip", wantVary: true},
		{name: "known Content-Length below minimum", respHeader: ct, body: "hello", contentLength: true, wantVary: true},
		{name: "known Content-Length above minimum", respHeader: ct, body: dynText, contentLength: true, wantEnc: "gzip", wantVary: true},
		{name: "flush commits small body", respHeader: ct, body: "tiny", flush: true, wantEnc: "gzip", wantVary: true},
		{name: "image is not compressible", respHeader: http.Header{"Content-Type": {"image/png"}}, body: dynText},
		{name: "image listed by WithMediaTypes", opts: []DynamicOption{WithMediaTypes("image/png")}, respHeader: http.Header{"Content-Type": {"image/png"}}, body: dynText, wantEnc: "gzip", wantVary: true},
		{name: "text dropped by WithMediaTypes", opts: []DynamicOption{WithMediaTypes("image/png")}, respHeader: ct, body: dynText},
		{name: "empty WithMediaTypes disables", opts: []DynamicOption{WithMediaTypes()}, respHeader: ct, body: dynText},
		{name: "json suffix", respHeader: http.Header{"Content-Type": {"application/manifest+json"}}, body: dynText, wantEnc: "gzip", wantVary: true},
		{name: "svg is compressible", respHeader: http.Header{"Content-Type": {"image/svg+xml"}}, body: dynText, wantEnc: "gzip", wantVary: true},
		{name: "event stream by default", respHeader: http.Header{"Content-Type": {"text/event-stream"}}, body: dynText},
		{name: "event stream when listed exactly", opts: []DynamicOption{WithMediaTypes("text/event-stream")}, respHeader: http.Header{"Content-Type": {"text/event-stream"}}, body: dynText, wantEnc: "gzip", wantVary: true},
		{name: "grpc is never compressed", respHeader: http.Header{"Content-Type": {"application/grpc"}}, body: dynText},
		{name: "grpc request is excluded", reqHeader: with(ae("gzip"), "Content-Type", "application/grpc"), respHeader: ct, body: dynText, wantVary: true},
		{name: "HEAD is identity", method: http.MethodHead, respHeader: ct, body: dynText, wantVary: true},
		{name: "Range request is identity", reqHeader: with(ae("gzip"), "Range", "bytes=0-9"), respHeader: ct, body: dynText, wantCode: 200, wantVary: true},
		{name: "206 from handler is identity", respHeader: ct, body: dynText, status: 206, wantCode: 206, wantVary: true},
		{name: "CONNECT is identity", method: http.MethodConnect, respHeader: ct, body: dynText, wantVary: true},
		{name: "upgrade request is identity", reqHeader: with(ae("gzip"), "Upgrade", "websocket", "Connection", "Upgrade"), respHeader: ct, body: dynText, wantVary: true},
		{name: "request no-transform", reqHeader: with(ae("gzip"), "Cache-Control", "no-transform"), respHeader: ct, body: dynText, wantVary: true},
		{name: "response no-transform", respHeader: with(ct, "Cache-Control", "public, no-transform"), body: dynText, wantVary: true},
		{name: "handler precompressed is untouched", respHeader: with(ct, "Content-Encoding", "br"), body: "already-br", wantEnc: "br", wantVary: true},
		{name: "Content-Range is identity", respHeader: with(ct, "Content-Range", "bytes 0-9/20"), body: dynText, wantVary: true},
		{name: "304 has Vary and no body", respHeader: ct, status: 304, wantCode: 304, wantVary: true},
		{name: "204 has no body", respHeader: ct, status: 204, wantCode: 204, wantVary: true},
		{name: "strong ETag becomes weak", respHeader: with(ct, "ETag", `"v1"`), body: dynText, wantEnc: "gzip", wantVary: true, wantETag: `W/"v1"`},
		{name: "weak ETag unchanged", respHeader: with(ct, "ETag", `W/"v1"`), body: dynText, wantEnc: "gzip", wantVary: true, wantETag: `W/"v1"`},
		{name: "Accept-Ranges dropped when encoded", respHeader: with(ct, "Accept-Ranges", "bytes"), body: dynText, wantEnc: "gzip", wantVary: true},
		{name: "sniffed HTML is compressed", respHeader: http.Header{}, body: "<!DOCTYPE html><html>" + dynText, wantEnc: "gzip", wantVary: true, wantType: "text/html; charset=utf-8"},
		{name: "sniffed PNG is identity", respHeader: http.Header{}, body: "\x89PNG\r\n\x1a\n" + dynText, wantType: "image/png"},
		{name: "handler Content-Type wins over sniffing", respHeader: http.Header{"Content-Type": {"application/json"}}, body: dynText, wantEnc: "gzip", wantVary: true, wantType: "application/json"},
		{name: "invalid option responds 500", opts: []DynamicOption{WithMinBytes(-1)}, respHeader: ct, body: dynText, wantCode: 500},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if tc.reqHeader == nil {
				tc.reqHeader = ae("gzip")
			}
			if tc.method == "" {
				tc.method = http.MethodGet
			}
			if tc.wantCode == 0 {
				tc.wantCode = http.StatusOK
			}
			respHeader := tc.respHeader
			if tc.contentLength {
				respHeader = with(respHeader, "Content-Length", strconv.Itoa(len(tc.body)))
			}
			handler := Dynamic(tc.opts...)(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				for k, v := range respHeader {
					w.Header()[k] = v
				}
				if tc.status != 0 {
					w.WriteHeader(tc.status)
				}
				if tc.body != "" {
					_, _ = io.WriteString(w, tc.body) // the recorder never fails
				}
				if tc.flush {
					w.(http.Flusher).Flush()
				}
			}))
			rec := serveWith(t, handler, tc.method, "/page", tc.reqHeader)
			if rec.Code != tc.wantCode {
				t.Fatalf("status got %d, want %d", rec.Code, tc.wantCode)
			}
			if got := rec.Header().Get("Content-Encoding"); got != tc.wantEnc {
				t.Errorf("Content-Encoding got %q, want %q", got, tc.wantEnc)
			}
			if got := hasVary(rec.Header(), "Accept-Encoding"); got != tc.wantVary {
				t.Errorf("Vary Accept-Encoding got %t (%q), want %t", got, rec.Header().Values("Vary"), tc.wantVary)
			}
			if tc.wantType != "" && rec.Header().Get("Content-Type") != tc.wantType {
				t.Errorf("Content-Type got %q, want %q", rec.Header().Get("Content-Type"), tc.wantType)
			}
			if tc.wantETag != "" && rec.Header().Get("ETag") != tc.wantETag {
				t.Errorf("ETag got %q, want %q", rec.Header().Get("ETag"), tc.wantETag)
			}
			if tc.wantEnc != "" && tc.wantEnc != "br" && (rec.Header().Get("Content-Length") != "" || rec.Header().Get("Accept-Ranges") != "") {
				t.Errorf("encoded response kept Content-Length=%q Accept-Ranges=%q", rec.Header().Get("Content-Length"), rec.Header().Get("Accept-Ranges"))
			}
			if tc.wantCode == http.StatusInternalServerError {
				return
			}
			switch {
			case tc.wantEnc == "gzip" && tc.method != http.MethodHead:
				if got := gunzipString(t, bytes.NewReader(rec.Body.Bytes())); got != tc.body {
					t.Errorf("decoded body length got %d, want %d", len(got), len(tc.body))
				}
			case tc.wantEnc == "":
				if got := rec.Body.String(); got != tc.body && tc.method != http.MethodHead {
					t.Errorf("identity body got %d bytes, want %d", len(got), len(tc.body))
				}
			}
		})
	}
}

func TestDynamicWithEncoderOrdering(t *testing.T) {
	fake := func() Encoder { return &countingEncoder{Writer: mustGzip(t)} }
	h := Dynamic(WithEncoder("x-fake", fake), WithEncoder("x-other", fake))(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain")
		_, _ = io.WriteString(w, dynText)
	}))
	tests := []struct {
		name   string
		accept string
		want   string
	}{
		{name: "registered coding precedes gzip on tie", accept: "gzip, x-fake", want: "x-fake"},
		{name: "first registered wins a tie", accept: "x-other, x-fake", want: "x-fake"},
		{name: "higher q for gzip wins", accept: "x-fake;q=0.5, gzip", want: "gzip"},
		{name: "q zero excludes the fake", accept: "x-fake;q=0, gzip", want: "gzip"},
		{name: "identity above the fake", accept: "identity;q=1, x-fake;q=0.9", want: ""},
		{name: "only the fake", accept: "x-fake", want: "x-fake"},
		{name: "gzip alone", accept: "gzip", want: "gzip"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			rec := serveWith(t, h, http.MethodGet, "/", ae(tc.accept))
			if got := rec.Header().Get("Content-Encoding"); got != tc.want {
				t.Fatalf("Content-Encoding got %q, want %q", got, tc.want)
			}
			if tc.want != "" && gunzipString(t, bytes.NewReader(rec.Body.Bytes())) != dynText {
				t.Errorf("body did not round trip through %s", tc.want)
			}
		})
	}
}

// countingEncoder is a gzip encoder that counts Close calls.
type countingEncoder struct {
	*gzip.Writer
	closes atomic.Int32
	fail   bool
}

func (e *countingEncoder) Close() error {
	e.closes.Add(1)
	if e.fail {
		return errors.New("close failed")
	}
	return e.Writer.Close()
}

func mustGzip(t *testing.T) *gzip.Writer {
	t.Helper()
	zw, err := gzip.NewWriterLevel(io.Discard, 5)
	if err != nil {
		t.Fatal(err)
	}
	return zw
}

func TestDynamicEncoderLifecycle(t *testing.T) {
	var made []*countingEncoder
	var mu sync.Mutex
	newEnc := func() Encoder {
		e := &countingEncoder{Writer: mustGzip(t)}
		mu.Lock()
		made = append(made, e)
		mu.Unlock()
		return e
	}
	body := func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain")
		_, _ = io.WriteString(w, dynText)
	}
	t.Run("normal finish closes once", func(t *testing.T) {
		h := Dynamic(WithEncoder("x-fake", newEnc))(http.HandlerFunc(body))
		rec := serveWith(t, h, http.MethodGet, "/", ae("x-fake"))
		if gunzipString(t, bytes.NewReader(rec.Body.Bytes())) != dynText {
			t.Fatal("round trip failed")
		}
		if n := made[len(made)-1].closes.Load(); n != 1 {
			t.Errorf("Close calls got %d, want 1", n)
		}
	})
	t.Run("panic never closes or pools", func(t *testing.T) {
		h := Dynamic(WithEncoder("x-fake", newEnc))(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/plain")
			_, _ = io.WriteString(w, dynText)
			w.(http.Flusher).Flush()
			panic(http.ErrAbortHandler)
		}))
		before := len(made)
		var recovered any
		func() {
			defer func() { recovered = recover() }()
			serveWith(t, h, http.MethodGet, "/", ae("x-fake"))
		}()
		if recovered != http.ErrAbortHandler {
			t.Fatalf("panic got %v, want http.ErrAbortHandler", recovered)
		}
		if len(made) <= before {
			t.Fatal("no encoder was built for the aborted response")
		}
		if n := made[before].closes.Load(); n != 0 {
			t.Errorf("aborted encoder closed %d times, want 0", n)
		}
	})
	t.Run("close error aborts instead of ending the stream", func(t *testing.T) {
		failing := func() Encoder {
			e := &countingEncoder{Writer: mustGzip(t), fail: true}
			return e
		}
		h := Dynamic(WithEncoder("x-fake", failing))(http.HandlerFunc(body))
		var recovered any
		func() {
			defer func() { recovered = recover() }()
			serveWith(t, h, http.MethodGet, "/", ae("x-fake"))
		}()
		if recovered != http.ErrAbortHandler {
			t.Fatalf("panic got %v, want http.ErrAbortHandler", recovered)
		}
	})
	t.Run("handler error after encoding start aborts", func(t *testing.T) {
		h := Dynamic()(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "text/plain")
			_, _ = io.WriteString(w, dynText)
			// Simulate a failed encoder write by flushing into a closed sink.
			dw := w.(*dynamicWriter)
			dw.fail()
		}))
		var recovered any
		func() {
			defer func() { recovered = recover() }()
			serveWith(t, h, http.MethodGet, "/", ae("gzip"))
		}()
		if recovered != http.ErrAbortHandler {
			t.Fatalf("panic got %v, want http.ErrAbortHandler", recovered)
		}
	})
}

func TestDynamicInvalidConfigurationResponds500(t *testing.T) {
	enc := func() Encoder { return nil }
	tests := []struct {
		name string
		opts []DynamicOption
	}{
		{name: "empty coding", opts: []DynamicOption{WithEncoder("", enc)}},
		{name: "identity is reserved", opts: []DynamicOption{WithEncoder("identity", enc)}},
		{name: "star is reserved", opts: []DynamicOption{WithEncoder("*", enc)}},
		{name: "space in coding", opts: []DynamicOption{WithEncoder("a b", enc)}},
		{name: "nil constructor", opts: []DynamicOption{WithEncoder("x-a", nil)}},
		{name: "duplicate coding", opts: []DynamicOption{WithEncoder("x-a", enc), WithEncoder("X-A", enc)}},
		{name: "gzip level too high", opts: []DynamicOption{WithGzipLevel(10)}},
		{name: "gzip level too low", opts: []DynamicOption{WithGzipLevel(-3)}},
		{name: "negative minimum", opts: []DynamicOption{WithMinBytes(-1)}},
		{name: "bare type", opts: []DynamicOption{WithMediaTypes("text")}},
		{name: "wildcard type", opts: []DynamicOption{WithMediaTypes("*")}},
		{name: "trailing slash", opts: []DynamicOption{WithMediaTypes("text/")}},
		{name: "empty suffix", opts: []DynamicOption{WithMediaTypes("+")}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			called := false
			h := Dynamic(tc.opts...)(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { called = true }))
			rec := serveWith(t, h, http.MethodGet, "/", ae("gzip"))
			if rec.Code != http.StatusInternalServerError || called {
				t.Errorf("got status=%d nextCalled=%t, want 500 and no call", rec.Code, called)
			}
		})
	}
	rec := serveWith(t, Dynamic()(nil), http.MethodGet, "/", nil)
	if rec.Code != http.StatusInternalServerError {
		t.Errorf("nil next got %d, want 500", rec.Code)
	}
}

func TestDynamicNilOptionIgnored(t *testing.T) {
	h := Dynamic(nil, WithMinBytes(0))(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain")
		_, _ = io.WriteString(w, "x")
	}))
	rec := serveWith(t, h, http.MethodGet, "/", ae("gzip"))
	if rec.Header().Get("Content-Encoding") != "gzip" {
		t.Errorf("Content-Encoding got %q, want gzip", rec.Header().Get("Content-Encoding"))
	}
}

// dynServer starts an HTTP/1.1 or HTTP/2 test server for h.
func dynServer(t *testing.T, h2 bool, h http.Handler) *httptest.Server {
	t.Helper()
	srv := httptest.NewUnstartedServer(h)
	srv.EnableHTTP2 = h2
	if h2 {
		srv.StartTLS()
	} else {
		srv.Start()
	}
	t.Cleanup(srv.Close)
	return srv
}

var protocols = []struct {
	name string
	h2   bool
}{{"HTTP/1.1", false}, {"HTTP/2", true}}

func dynGet(t *testing.T, srv *httptest.Server, path string) *http.Response {
	t.Helper()
	req, err := http.NewRequest(http.MethodGet, srv.URL+path, nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Accept-Encoding", "gzip")
	resp, err := srv.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = resp.Body.Close() })
	return resp
}

func TestDynamicRoundTripOverRealProtocols(t *testing.T) {
	for _, p := range protocols {
		t.Run(p.name, func(t *testing.T) {
			h := Dynamic()(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "text/html; charset=utf-8")
				w.Header().Set("ETag", `"v1"`)
				w.Header().Set("Trailer", "X-Sum")
				_, _ = io.WriteString(w, dynText)
				w.Header().Set("X-Sum", strconv.Itoa(len(dynText)))
			}))
			srv := dynServer(t, p.h2, h)
			resp := dynGet(t, srv, "/")
			wantMajor := 1
			if p.h2 {
				wantMajor = 2
			}
			if resp.ProtoMajor != wantMajor {
				t.Fatalf("protocol major got %d, want %d", resp.ProtoMajor, wantMajor)
			}
			if got := resp.Header.Get("Content-Encoding"); got != "gzip" {
				t.Fatalf("Content-Encoding got %q, want gzip", got)
			}
			if got := resp.Header.Get("ETag"); got != `W/"v1"` {
				t.Errorf("ETag got %q, want weak", got)
			}
			if got := gunzipString(t, resp.Body); got != dynText {
				t.Errorf("decoded body got %d bytes, want %d", len(got), len(dynText))
			}
			if got := resp.Trailer.Get("X-Sum"); got != strconv.Itoa(len(dynText)) {
				t.Errorf("trailer X-Sum got %q, want %d", got, len(dynText))
			}
		})
	}
}

func TestDynamicStreamsFirstChunkBeforeHandlerContinues(t *testing.T) {
	for _, p := range protocols {
		t.Run(p.name, func(t *testing.T) {
			release := make(chan struct{})
			var once sync.Once
			closeRelease := func() { once.Do(func() { close(release) }) }
			defer closeRelease()
			h := Dynamic()(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "text/plain; charset=utf-8")
				_, _ = io.WriteString(w, "chunk-1\n")
				w.(http.Flusher).Flush()
				select {
				case <-release:
				case <-r.Context().Done():
					return
				}
				_, _ = io.WriteString(w, "chunk-2\n")
			}))
			srv := dynServer(t, p.h2, h)
			resp := dynGet(t, srv, "/")
			zr, err := gzip.NewReader(resp.Body)
			if err != nil {
				t.Fatalf("gzip header before chunk 2: %v", err)
			}
			br := bufio.NewReader(zr)
			line := make(chan string, 1)
			go func() {
				s, _ := br.ReadString('\n')
				line <- s
			}()
			select {
			case got := <-line:
				if got != "chunk-1\n" {
					t.Fatalf("chunk 1 got %q, want %q", got, "chunk-1\n")
				}
			case <-time.After(5 * time.Second):
				t.Fatal("chunk 1 did not arrive while the handler was blocked")
			}
			closeRelease()
			rest, err := io.ReadAll(br)
			if err != nil || string(rest) != "chunk-2\n" {
				t.Errorf("rest got %q err=%v, want chunk-2", rest, err)
			}
		})
	}
}

func TestDynamicAbortMidBodyIsNotCompleted(t *testing.T) {
	for _, p := range protocols {
		t.Run(p.name, func(t *testing.T) {
			h := Dynamic()(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "text/plain")
				_, _ = io.WriteString(w, dynText)
				w.(http.Flusher).Flush()
				panic(http.ErrAbortHandler)
			}))
			srv := dynServer(t, p.h2, h)
			resp := dynGet(t, srv, "/")
			zr, err := gzip.NewReader(resp.Body)
			if err == nil {
				var got []byte
				got, err = io.ReadAll(zr)
				if err == nil && string(got) == dynText {
					t.Fatal("aborted response decoded as complete")
				}
			}
			if err == nil {
				t.Fatal("aborted response ended without an error")
			}
		})
	}
}

func TestDynamicNoRewriteThroughUnwrap(t *testing.T) {
	for _, p := range protocols {
		t.Run(p.name, func(t *testing.T) {
			var rawErr, deadlineErr error
			h := Dynamic()(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "text/plain")
				_, _ = io.WriteString(w, dynText)
				raw := w.(interface{ Unwrap() http.ResponseWriter }).Unwrap()
				_, rawErr = raw.Write([]byte("RAW-BYTES"))
				rc := http.NewResponseController(w)
				deadlineErr = rc.SetWriteDeadline(time.Now().Add(time.Minute))
				_ = rc.Flush()
			}))
			srv := dynServer(t, p.h2, h)
			resp := dynGet(t, srv, "/")
			if rawErr == nil {
				t.Errorf("raw write through Unwrap succeeded")
			}
			if deadlineErr != nil {
				t.Errorf("deadline through Unwrap: %v", deadlineErr)
			}
			if got := gunzipString(t, resp.Body); got != dynText {
				t.Errorf("stream corrupted: got %d bytes, want %d", len(got), len(dynText))
			}
		})
	}
}

func TestDynamicEarlyHintsPassThrough(t *testing.T) {
	for _, p := range protocols {
		t.Run(p.name, func(t *testing.T) {
			h := Dynamic()(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Add("Link", "</app.css>; rel=preload")
				w.WriteHeader(http.StatusEarlyHints)
				w.Header().Set("Content-Type", "text/html; charset=utf-8")
				_, _ = io.WriteString(w, dynText)
			}))
			srv := dynServer(t, p.h2, h)
			var got103 []string
			trace := &httptrace.ClientTrace{
				Got1xxResponse: func(code int, header textproto.MIMEHeader) error {
					if code == http.StatusEarlyHints {
						got103 = append(got103, header.Get("Link"))
					}
					return nil
				},
			}
			req, err := http.NewRequestWithContext(httptrace.WithClientTrace(t.Context(), trace), http.MethodGet, srv.URL+"/", nil)
			if err != nil {
				t.Fatal(err)
			}
			req.Header.Set("Accept-Encoding", "gzip")
			resp, err := srv.Client().Do(req)
			if err != nil {
				t.Fatal(err)
			}
			defer resp.Body.Close()
			if len(got103) != 1 || got103[0] != "</app.css>; rel=preload" {
				t.Errorf("103 Link headers got %q", got103)
			}
			if resp.StatusCode != http.StatusOK || resp.Header.Get("Content-Encoding") != "gzip" {
				t.Errorf("final got status=%d encoding=%q", resp.StatusCode, resp.Header.Get("Content-Encoding"))
			}
			if got := gunzipString(t, resp.Body); got != dynText {
				t.Errorf("body got %d bytes, want %d", len(got), len(dynText))
			}
		})
	}
}

func TestDynamicConcurrentRequestsUnderRace(t *testing.T) {
	h := Dynamic()(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain")
		for i := range 4 {
			_, _ = io.WriteString(w, fmt.Sprintf("%s-%d;", dynText, i))
		}
	}))
	srv := dynServer(t, false, h)
	var want string
	for i := range 4 {
		want += fmt.Sprintf("%s-%d;", dynText, i)
	}
	var wg sync.WaitGroup
	for range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 4 {
				req, err := http.NewRequest(http.MethodGet, srv.URL+"/", nil)
				if err != nil {
					t.Error(err)
					return
				}
				req.Header.Set("Accept-Encoding", "gzip")
				resp, err := srv.Client().Do(req)
				if err != nil {
					t.Error(err)
					return
				}
				zr, err := gzip.NewReader(resp.Body)
				if err != nil {
					t.Error(err)
				} else if b, err := io.ReadAll(zr); err != nil || string(b) != want {
					t.Errorf("concurrent body mismatch: len=%d err=%v", len(b), err)
				}
				_ = resp.Body.Close()
			}
		}()
	}
	wg.Wait()
}

func TestDynamicWrapsFileWithoutDoubleEncoding(t *testing.T) {
	gz := func(s string) []byte {
		var buf bytes.Buffer
		zw := gzip.NewWriter(&buf)
		_, _ = zw.Write([]byte(s))
		_ = zw.Close()
		return buf.Bytes()
	}
	withSibling := fstest.MapFS{
		"page.html":    {Data: []byte(dynText)},
		"page.html.gz": {Data: gz(dynText)},
	}
	plainOnly := fstest.MapFS{"page.html": {Data: []byte(dynText)}}
	tests := []struct {
		name     string
		fsys     fstest.MapFS
		header   http.Header
		wantEnc  string
		wantBody string
		wantCode int
	}{
		{name: "precompressed sibling passes through once", fsys: withSibling, header: ae("gzip"), wantEnc: "gzip", wantBody: dynText, wantCode: 200},
		{name: "dynamic encodes a plain file once", fsys: plainOnly, header: ae("gzip"), wantEnc: "gzip", wantBody: dynText, wantCode: 200},
		{name: "identity for unaccepted coding", fsys: plainOnly, header: ae("br"), wantBody: dynText, wantCode: 200},
		{name: "range stays identity", fsys: plainOnly, header: http.Header{"Accept-Encoding": {"gzip"}, "Range": {"bytes=0-4"}}, wantBody: dynText[:5], wantCode: 206},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			h := Dynamic()(File(tc.fsys, "page.html"))
			rec := serveWith(t, h, http.MethodGet, "/page.html", tc.header)
			if rec.Code != tc.wantCode {
				t.Fatalf("status got %d, want %d", rec.Code, tc.wantCode)
			}
			if got := rec.Header().Get("Content-Encoding"); got != tc.wantEnc {
				t.Fatalf("Content-Encoding got %q, want %q", got, tc.wantEnc)
			}
			body := rec.Body.Bytes()
			if tc.wantEnc == "gzip" {
				body = []byte(gunzipString(t, bytes.NewReader(body)))
			}
			if string(body) != tc.wantBody {
				t.Errorf("body got %d bytes, want %d (double encoding?)", len(body), len(tc.wantBody))
			}
			if n := countVary(rec.Header(), "Accept-Encoding"); n != 1 {
				t.Errorf("Vary Accept-Encoding appears %d times, want once", n)
			}
		})
	}
}

func TestDynamicMinimumBoundary(t *testing.T) {
	for _, tc := range []struct {
		n    int
		want string
	}{{511, ""}, {512, "gzip"}} {
		t.Run(strconv.Itoa(tc.n), func(t *testing.T) {
			h := Dynamic()(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "text/plain")
				_, _ = io.WriteString(w, strings.Repeat("a", tc.n))
			}))
			rec := serveWith(t, h, http.MethodGet, "/", ae("gzip"))
			if got := rec.Header().Get("Content-Encoding"); got != tc.want {
				t.Errorf("Content-Encoding got %q, want %q", got, tc.want)
			}
		})
	}
}

func BenchmarkDynamicGzip(b *testing.B) {
	body := []byte(strings.Repeat("benchmark body text for the dynamic gzip path ", 400))
	h := Dynamic()(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_, _ = w.Write(body)
	}))
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req.Header.Set("Accept-Encoding", "gzip")
	b.SetBytes(int64(len(body)))
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
	}
}
