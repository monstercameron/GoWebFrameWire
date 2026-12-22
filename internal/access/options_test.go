//go:build !js || !wasm

package access

import (
	"bytes"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func newTextLogger(buf *bytes.Buffer) *slog.Logger {
	return slog.New(slog.NewTextHandler(buf, nil))
}

func TestWrapWithCompletionRecordHasRequestBasicsWithoutQuery(t *testing.T) {
	var logs bytes.Buffer
	h := WrapWith(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Handlers may mutate the request; the record keeps the original basics.
		r.URL.Path = "/mutated"
		w.Header().Set("Content-Encoding", "br")
		_, _ = io.WriteString(w, "hello")
	}), Options{Logger: newTextLogger(&logs)})
	req := httptest.NewRequest(http.MethodPost, "http://example.test/orders/7?token=secret", nil)
	req.Proto, req.ProtoMajor, req.ProtoMinor = "HTTP/2.0", 2, 0
	h.ServeHTTP(httptest.NewRecorder(), req)

	got := logs.String()
	for _, want := range []string{"method=POST", "path=/orders/7", "proto=HTTP/2.0", "bytes=5", "content_encoding=br", "status=200"} {
		if !strings.Contains(got, want) {
			t.Errorf("log = %q, missing %s", got, want)
		}
	}
	for _, leak := range []string{"token", "secret", "example.test", "/mutated"} {
		if strings.Contains(got, leak) {
			t.Errorf("log = %q, leaked %q", got, leak)
		}
	}
}

func TestWrapWithOmitsContentEncodingWhenUnset(t *testing.T) {
	var logs bytes.Buffer
	h := WrapWith(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, "plain")
	}), Options{Logger: newTextLogger(&logs)})
	h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/", nil))
	if strings.Contains(logs.String(), "content_encoding") {
		t.Fatalf("log = %q, want no content_encoding", logs.String())
	}
}

func TestWrapWithCountsBytesThroughEveryWritePath(t *testing.T) {
	const body = "0123456789"
	tests := []struct {
		name  string
		write func(w http.ResponseWriter)
	}{
		{name: "write", write: func(w http.ResponseWriter) { _, _ = io.WriteString(w, body) }},
		{name: "readfrom", write: func(w http.ResponseWriter) { _, _ = io.Copy(w, strings.NewReader(body)) }},
		{name: "readfrom fallback", write: func(w http.ResponseWriter) {
			_, _ = io.Copy(w.(io.ReaderFrom).(io.Writer), strings.NewReader(body))
		}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var logs bytes.Buffer
			h := WrapWith(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { tc.write(w) }), Options{Logger: newTextLogger(&logs)})
			h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/", nil))
			if !strings.Contains(logs.String(), "bytes=10") {
				t.Fatalf("log = %q, want bytes=10 once", logs.String())
			}
		})
	}
}

func TestWrapWithReadFromOverRealServerCountsBytes(t *testing.T) {
	var logs bytes.Buffer
	srv := httptest.NewServer(WrapWith(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if _, ok := w.(io.ReaderFrom); !ok {
			t.Error("tracking writer lost io.ReaderFrom")
		}
		_, _ = io.Copy(w, strings.NewReader(strings.Repeat("x", 4096)))
	}), Options{Logger: newTextLogger(&logs)}))
	t.Cleanup(srv.Close)
	resp, err := http.Get(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	body, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if err != nil {
		t.Fatal(err)
	}
	srv.Close()
	if len(body) != 4096 {
		t.Fatalf("body length = %d, want 4096", len(body))
	}
	if !strings.Contains(logs.String(), "bytes=4096") {
		t.Fatalf("log = %q, want bytes=4096", logs.String())
	}
}

func TestWrapWithSkipAndFieldsRunOncePerRequest(t *testing.T) {
	tests := []struct {
		name      string
		skip      func(*http.Request, int) bool
		fields    func(*http.Request) []slog.Attr
		wantLog   bool
		wantAttr  string
		wantLevel string
	}{
		{name: "skipped", skip: func(r *http.Request, status int) bool { return r.URL.Path == "/readyz" && status == 200 }, wantLog: false},
		{name: "fields added", fields: func(r *http.Request) []slog.Attr {
			return []slog.Attr{slog.String("route", "orders")}
		}, wantLog: true, wantAttr: "route=orders"},
		{name: "skip panic keeps record", skip: func(*http.Request, int) bool { panic("boom") }, wantLog: true},
		{name: "fields panic keeps record without fields", fields: func(*http.Request) []slog.Attr { panic("boom") }, wantLog: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var logs bytes.Buffer
			var skipCalls, fieldCalls int
			opts := Options{Logger: newTextLogger(&logs), Skip: func(r *http.Request, s int) bool {
				skipCalls++
				if tc.skip == nil {
					return false
				}
				return tc.skip(r, s)
			}, Fields: func(r *http.Request) []slog.Attr {
				fieldCalls++
				if tc.fields == nil {
					return nil
				}
				return tc.fields(r)
			}}
			h := WrapWith(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {}), opts)
			h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/readyz", nil))
			if skipCalls != 1 || fieldCalls > 1 {
				t.Fatalf("skip calls = %d, field calls = %d, want once each", skipCalls, fieldCalls)
			}
			got := logs.String()
			if has := strings.Contains(got, "http request complete"); has != tc.wantLog {
				t.Fatalf("log = %q, has completion = %v, want %v", got, has, tc.wantLog)
			}
			if tc.wantAttr != "" && !strings.Contains(got, tc.wantAttr) {
				t.Fatalf("log = %q, missing %s", got, tc.wantAttr)
			}
		})
	}
}

func TestWrapWithLevelAndNilLoggerDisableRecords(t *testing.T) {
	var logs bytes.Buffer
	h := WrapWith(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}), Options{
		Logger: newTextLogger(&logs),
		Level:  slog.LevelWarn,
	})
	h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/", nil))
	if !strings.Contains(logs.String(), "level=WARN") {
		t.Fatalf("log = %q, want level=WARN", logs.String())
	}

	var hookRan bool
	quiet := WrapWith(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}), Options{
		Skip:   func(*http.Request, int) bool { hookRan = true; return false },
		Fields: func(*http.Request) []slog.Attr { hookRan = true; return nil },
	})
	quiet.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/", nil))
	if hookRan {
		t.Fatal("hooks ran without a logger")
	}
}

func TestWrapWithPanicRecordHasContextAndBoundedStackButNoValue(t *testing.T) {
	const secret = "payload-credential-value"
	var logs bytes.Buffer
	h := WrapWith(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		panic(secret)
	}), Options{Logger: newTextLogger(&logs)})
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/items/9?password=hidden", nil))

	got := logs.String()
	for _, want := range []string{`msg="http handler panic"`, "method=POST", "path=/items/9", "panic_type=string", "stack="} {
		if !strings.Contains(got, want) {
			t.Errorf("log = %q, missing %s", got, want)
		}
	}
	if strings.Contains(got, secret) || strings.Contains(got, "password") || strings.Contains(got, "hidden") {
		t.Fatalf("log contains panic value or query: %q", got)
	}
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d, want 500", rec.Code)
	}
}

func TestPanicStackIsBounded(t *testing.T) {
	if got := len(PanicStack()); got == 0 || got > MaxStackBytes {
		t.Fatalf("stack length = %d, want within (0, %d]", got, MaxStackBytes)
	}
}

func TestWrapWithPanicPageRendersBeforeCommit(t *testing.T) {
	tests := []struct {
		name       string
		page       PanicFunc
		wantCode   int
		wantBody   string
		wantCalled bool
	}{
		{
			name: "default status is 500",
			page: func(w http.ResponseWriter, _ *http.Request, _ any, _ []byte) {
				_, _ = io.WriteString(w, "branded")
			},
			wantCode: http.StatusInternalServerError, wantBody: "branded", wantCalled: true,
		},
		{
			name: "explicit status is kept",
			page: func(w http.ResponseWriter, _ *http.Request, _ any, stack []byte) {
				if len(stack) == 0 {
					panic("stack missing")
				}
				w.WriteHeader(http.StatusTeapot)
				_, _ = io.WriteString(w, "teapot")
			},
			wantCode: http.StatusTeapot, wantBody: "teapot", wantCalled: true,
		},
		{
			name:     "page panics falls back",
			page:     func(http.ResponseWriter, *http.Request, any, []byte) { panic("page failed") },
			wantCode: http.StatusInternalServerError, wantBody: "Internal Server Error", wantCalled: true,
		},
		{
			name:     "page writes nothing falls back",
			page:     func(http.ResponseWriter, *http.Request, any, []byte) {},
			wantCode: http.StatusInternalServerError, wantBody: "Internal Server Error", wantCalled: true,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var logs bytes.Buffer
			var called bool
			page := func(w http.ResponseWriter, r *http.Request, v any, s []byte) {
				called = true
				tc.page(w, r, v, s)
			}
			h := WrapWith(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Set-Cookie", "leak=1")
				w.Header().Set("X-Partial", "1")
				panic("boom")
			}), Options{Logger: newTextLogger(&logs), Panic: page})
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
			if called != tc.wantCalled {
				t.Fatalf("page called = %v, want %v", called, tc.wantCalled)
			}
			if rec.Code != tc.wantCode {
				t.Fatalf("status = %d, want %d", rec.Code, tc.wantCode)
			}
			if !strings.Contains(rec.Body.String(), tc.wantBody) {
				t.Fatalf("body = %q, want %q", rec.Body.String(), tc.wantBody)
			}
			if rec.Header().Get("Set-Cookie") != "" || rec.Header().Get("X-Partial") != "" {
				t.Fatalf("panic response retained handler headers: %v", rec.Header())
			}
			if rec.Header().Get(requestIDHeader) == "" {
				t.Fatal("panic response lacks request ID")
			}
		})
	}
}

func TestWrapWithPanicPageAfterCommitIsNotCalledAndAborts(t *testing.T) {
	var logs bytes.Buffer
	var called bool
	h := WrapWith(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusAccepted)
		panic("late")
	}), Options{Logger: newTextLogger(&logs), Panic: func(http.ResponseWriter, *http.Request, any, []byte) { called = true }})
	rec := httptest.NewRecorder()
	var got any
	func() {
		defer func() { got = recover() }()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
	}()
	if err, ok := got.(error); !ok || !errors.Is(err, http.ErrAbortHandler) {
		t.Fatalf("panic = %v, want http.ErrAbortHandler", got)
	}
	if called {
		t.Fatal("panic page called after commit")
	}
	if rec.Code != http.StatusAccepted {
		t.Fatalf("status = %d, want 202", rec.Code)
	}
	if !strings.Contains(logs.String(), `msg="http handler panic"`) || !strings.Contains(logs.String(), "stack=") {
		t.Fatalf("committed panic not logged with stack: %q", logs.String())
	}
}

func TestWrapWithPageAfterCommitPanicAborts(t *testing.T) {
	var logs bytes.Buffer
	h := WrapWith(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { panic("first") }), Options{
		Logger: newTextLogger(&logs),
		Panic: func(w http.ResponseWriter, _ *http.Request, _ any, _ []byte) {
			_, _ = io.WriteString(w, "partial")
			panic("page")
		},
	})
	rec := httptest.NewRecorder()
	var got any
	func() {
		defer func() { got = recover() }()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
	}()
	if err, ok := got.(error); !ok || !errors.Is(err, http.ErrAbortHandler) {
		t.Fatalf("panic = %v, want http.ErrAbortHandler", got)
	}
	if !strings.Contains(logs.String(), `msg="http panic handler panic"`) {
		t.Fatalf("page panic not logged: %q", logs.String())
	}
}

func TestWrapWithAbortHandlerNeverCallsPageOrLogsPanic(t *testing.T) {
	var logs bytes.Buffer
	var called bool
	h := WrapWith(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { panic(http.ErrAbortHandler) }), Options{
		Logger: newTextLogger(&logs),
		Panic:  func(http.ResponseWriter, *http.Request, any, []byte) { called = true },
	})
	var got any
	func() {
		defer func() { got = recover() }()
		h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/", nil))
	}()
	if got != http.ErrAbortHandler {
		t.Fatalf("panic = %v, want http.ErrAbortHandler", got)
	}
	if called {
		t.Fatal("panic page called for ErrAbortHandler")
	}
	if strings.Contains(logs.String(), "panic") {
		t.Fatalf("ErrAbortHandler logged as panic: %q", logs.String())
	}
}
