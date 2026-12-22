//go:build !js || !wasm

package wire_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/monstercameron/GoWebFrameWerks/app"
	wire "github.com/monstercameron/GoWebFrameWire/wire"
)

// syncBuffer serializes writes from the diagnostic worker and test readers.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func shutdownOK(t *testing.T, s *wire.Server) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := s.Shutdown(ctx); err != nil {
		t.Fatalf("shutdown: %v", err)
	}
}

func TestAccessLogCompletionRecordOverRealHTTP(t *testing.T) {
	var logs syncBuffer
	s, err := wire.New(wire.WithLogger(slog.New(slog.NewTextHandler(&logs, nil))))
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(s.Wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Encoding", "gzip")
		_, _ = io.Copy(w, strings.NewReader(strings.Repeat("y", 1000)))
	})))
	t.Cleanup(srv.Close)

	resp, err := srv.Client().Get(srv.URL + "/reports/daily?token=abc123")
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	srv.Close()
	shutdownOK(t, s)

	got := logs.String()
	for _, want := range []string{
		`msg="http request complete"`, "method=GET", "path=/reports/daily",
		"proto=HTTP/1.1", "bytes=1000", "content_encoding=gzip", "status=200",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("completion record = %q, missing %s", got, want)
		}
	}
	if strings.Contains(got, "token") || strings.Contains(got, "abc123") {
		t.Errorf("completion record leaked the query: %q", got)
	}
}

func TestAccessLogOptionsShapeCompletionRecord(t *testing.T) {
	tests := []struct {
		name        string
		access      wire.AccessLog
		path        string
		wantLog     bool
		wantContain []string
		wantAbsent  []string
	}{
		{
			name:        "level and fields",
			access:      wire.AccessLog{Level: slog.LevelWarn, Fields: func(*http.Request) []slog.Attr { return []slog.Attr{slog.String("route", "orders")} }},
			path:        "/orders",
			wantLog:     true,
			wantContain: []string{"level=WARN", "route=orders"},
		},
		{
			name:       "skip silences a probe",
			access:     wire.AccessLog{Skip: func(r *http.Request, status int) bool { return r.URL.Path == "/readyz" && status == 200 }},
			path:       "/readyz",
			wantLog:    false,
			wantAbsent: []string{"http request complete"},
		},
		{
			name:        "skip only matching requests",
			access:      wire.AccessLog{Skip: func(r *http.Request, status int) bool { return r.URL.Path == "/readyz" }},
			path:        "/orders",
			wantLog:     true,
			wantContain: []string{"path=/orders"},
		},
		{
			name:        "panicking skip keeps the record",
			access:      wire.AccessLog{Skip: func(*http.Request, int) bool { panic("skip failed") }},
			path:        "/orders",
			wantLog:     true,
			wantContain: []string{"status=200"},
		},
		{
			name:        "panicking fields keep the record without fields",
			access:      wire.AccessLog{Fields: func(*http.Request) []slog.Attr { panic("fields failed") }},
			path:        "/orders",
			wantLog:     true,
			wantContain: []string{"status=200"},
			wantAbsent:  []string{"fields failed"},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var logs syncBuffer
			s, err := wire.New(wire.WithLogger(slog.New(slog.NewTextHandler(&logs, nil))), wire.WithAccessLog(tc.access))
			if err != nil {
				t.Fatal(err)
			}
			h := s.Wrap(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
			h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, tc.path, nil))
			shutdownOK(t, s)
			got := logs.String()
			if has := strings.Contains(got, "http request complete"); has != tc.wantLog {
				t.Fatalf("log = %q, has completion = %v, want %v", got, has, tc.wantLog)
			}
			for _, want := range tc.wantContain {
				if !strings.Contains(got, want) {
					t.Errorf("log = %q, missing %s", got, want)
				}
			}
			for _, absent := range tc.wantAbsent {
				if strings.Contains(got, absent) {
					t.Errorf("log = %q, contains %q", got, absent)
				}
			}
		})
	}
}

func TestAccessLogCarriesRequestContextToSink(t *testing.T) {
	var mu sync.Mutex
	var ids []string
	sink := contextRecorder{record: func(ctx context.Context) {
		mu.Lock()
		defer mu.Unlock()
		ids = append(ids, app.RequestIDFromContext(ctx))
	}}
	s, err := wire.New(wire.WithLogger(slog.New(sink)))
	if err != nil {
		t.Fatal(err)
	}
	rec := httptest.NewRecorder()
	s.Wrap(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {})).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
	shutdownOK(t, s)
	mu.Lock()
	defer mu.Unlock()
	if len(ids) != 1 || ids[0] == "" || ids[0] != rec.Header().Get(app.HeaderFWRequestID) {
		t.Fatalf("sink request IDs = %q, want the response request ID %q", ids, rec.Header().Get(app.HeaderFWRequestID))
	}
}

// contextRecorder is a slog.Handler that reports each record's context.
type contextRecorder struct {
	record func(context.Context)
}

func (h contextRecorder) Enabled(context.Context, slog.Level) bool { return true }
func (h contextRecorder) Handle(ctx context.Context, _ slog.Record) error {
	h.record(ctx)
	return nil
}
func (h contextRecorder) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h contextRecorder) WithGroup(string) slog.Handler      { return h }

func TestPanicRecordHasContextAndStackButNoValue(t *testing.T) {
	const secret = "payload-secret-value"
	var logs syncBuffer
	s, err := wire.New(wire.WithLogger(slog.New(slog.NewTextHandler(&logs, nil))))
	if err != nil {
		t.Fatal(err)
	}
	rec := httptest.NewRecorder()
	s.Wrap(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		panic(secret)
	})).ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/items?key=hidden", nil))
	shutdownOK(t, s)

	got := logs.String()
	for _, want := range []string{`msg="http handler panic"`, "method=POST", "path=/items", "panic_type=string", "stack="} {
		if !strings.Contains(got, want) {
			t.Errorf("panic record = %q, missing %s", got, want)
		}
	}
	if strings.Contains(got, secret) || strings.Contains(got, "hidden") {
		t.Fatalf("panic record leaked value or query: %q", got)
	}
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d, want 500", rec.Code)
	}
}

func TestPanicHandlerRendersApplicationPage(t *testing.T) {
	var logs syncBuffer
	var gotValue any
	var gotStack []byte
	s, err := wire.New(
		wire.WithLogger(slog.New(slog.NewTextHandler(&logs, nil))),
		wire.WithPanicHandler(func(w http.ResponseWriter, _ *http.Request, value any, stack []byte) {
			gotValue, gotStack = value, stack
			_, _ = io.WriteString(w, "branded error page")
		}),
	)
	if err != nil {
		t.Fatal(err)
	}
	rec := httptest.NewRecorder()
	s.Wrap(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		panic("boom")
	})).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
	shutdownOK(t, s)

	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d, want default 500", rec.Code)
	}
	if rec.Body.String() != "branded error page" {
		t.Fatalf("body = %q, want the application page", rec.Body.String())
	}
	if gotValue != "boom" || len(gotStack) == 0 || len(gotStack) > 64<<10 {
		t.Fatalf("page received value %v and stack length %d, want boom and a bounded stack", gotValue, len(gotStack))
	}
	if strings.Contains(logs.String(), "boom") {
		t.Fatalf("panic value was logged: %q", logs.String())
	}
}

func TestPanicHandlerFallbackAndCommitBehaviour(t *testing.T) {
	tests := []struct {
		name       string
		page       http.HandlerFunc
		handler    http.HandlerFunc
		wantCode   int
		wantBody   string
		wantCalled bool
		wantAbort  bool
	}{
		{
			name:       "page panics falls back to plain 500",
			page:       func(http.ResponseWriter, *http.Request) {},
			handler:    func(http.ResponseWriter, *http.Request) { panic("first") },
			wantCode:   http.StatusInternalServerError,
			wantBody:   "Internal Server Error",
			wantCalled: true,
		},
		{
			name:       "explicit page status is kept",
			handler:    func(http.ResponseWriter, *http.Request) { panic("first") },
			wantCode:   http.StatusTeapot,
			wantCalled: true,
		},
		{
			name:      "committed response skips page and aborts",
			handler:   func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusAccepted); panic("late") },
			wantCode:  http.StatusAccepted,
			wantAbort: true,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var logs syncBuffer
			called := false
			page := tc.page
			if tc.wantCode == http.StatusTeapot {
				page = func(w http.ResponseWriter, _ *http.Request) {
					w.WriteHeader(http.StatusTeapot)
				}
			}
			s, err := wire.New(
				wire.WithLogger(slog.New(slog.NewTextHandler(&logs, nil))),
				wire.WithPanicHandler(func(w http.ResponseWriter, r *http.Request, value any, stack []byte) {
					called = true
					if page != nil {
						page(w, r)
					}
				}),
			)
			if err != nil {
				t.Fatal(err)
			}
			rec := httptest.NewRecorder()
			var got any
			func() {
				defer func() { got = recover() }()
				s.Wrap(tc.handler).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
			}()
			shutdownOK(t, s)
			if called != tc.wantCalled {
				t.Fatalf("page called = %v, want %v", called, tc.wantCalled)
			}
			if tc.wantAbort {
				if err, ok := got.(error); !ok || !errors.Is(err, http.ErrAbortHandler) {
					t.Fatalf("panic = %v, want http.ErrAbortHandler", got)
				}
			} else if got != nil {
				t.Fatalf("unexpected panic = %v", got)
			}
			if rec.Code != tc.wantCode {
				t.Fatalf("status = %d, want %d", rec.Code, tc.wantCode)
			}
			if tc.wantBody != "" && !strings.Contains(rec.Body.String(), tc.wantBody) {
				t.Fatalf("body = %q, want %q", rec.Body.String(), tc.wantBody)
			}
			if tc.wantAbort && !strings.Contains(logs.String(), "stack=") {
				t.Fatalf("committed panic not logged with stack: %q", logs.String())
			}
		})
	}
}

func TestAbortHandlerIsNeverLoggedOrRendered(t *testing.T) {
	var logs syncBuffer
	called := false
	s, err := wire.New(
		wire.WithLogger(slog.New(slog.NewTextHandler(&logs, nil))),
		wire.WithPanicHandler(func(http.ResponseWriter, *http.Request, any, []byte) { called = true }),
	)
	if err != nil {
		t.Fatal(err)
	}
	var got any
	func() {
		defer func() { got = recover() }()
		s.Wrap(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { panic(http.ErrAbortHandler) })).
			ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/", nil))
	}()
	shutdownOK(t, s)
	if got != http.ErrAbortHandler {
		t.Fatalf("panic = %v, want http.ErrAbortHandler", got)
	}
	if called {
		t.Fatal("panic page called for http.ErrAbortHandler")
	}
	if strings.Contains(logs.String(), "panic") {
		t.Fatalf("http.ErrAbortHandler logged as a panic: %q", logs.String())
	}
}

func TestDroppedLogsCountsQueueOverflow(t *testing.T) {
	var zero *wire.Server
	if got := zero.DroppedLogs(); got != 0 {
		t.Fatalf("nil server DroppedLogs = %d, want 0", got)
	}
	var empty wire.Server
	if got := empty.DroppedLogs(); got != 0 {
		t.Fatalf("zero-value DroppedLogs = %d, want 0", got)
	}

	release := make(chan struct{})
	entered := make(chan struct{}, 1)
	s, err := wire.New(wire.WithLogger(slog.New(blockingHandler{entered: entered, release: release})))
	if err != nil {
		t.Fatal(err)
	}
	h := s.Wrap(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/", nil))
	<-entered
	const requests = 300
	for range requests - 1 {
		h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/", nil))
	}
	if got := s.DroppedLogs(); got == 0 {
		t.Fatalf("DroppedLogs = 0 after %d records with a blocked sink, want overflow", requests)
	}
	close(release)
	shutdownOK(t, s)
}

type blockingHandler struct {
	entered chan<- struct{}
	release <-chan struct{}
}

func (h blockingHandler) Enabled(context.Context, slog.Level) bool { return true }
func (h blockingHandler) Handle(context.Context, slog.Record) error {
	select {
	case h.entered <- struct{}{}:
	default:
	}
	<-h.release
	return nil
}
func (h blockingHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h blockingHandler) WithGroup(string) slog.Handler      { return h }
