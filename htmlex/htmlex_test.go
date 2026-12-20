//go:build !js || !wasm

package htmlex

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/monstercameron/GoWebFrameWerks/app"
	"github.com/monstercameron/GoWebFrameWerks/h"
)

func fragment(t *testing.T, id string, strategy Strategy, text string) Fragment {
	t.Helper()
	f, err := New(id, strategy, h.Div(h.T(text)))
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	return f
}

func TestAction(t *testing.T) {
	for _, method := range []string{"GET", "POST", "PUT", "PATCH", "DELETE"} {
		item, err := Action(method, "/parts/posts?view=recent")
		if err != nil || item == nil {
			t.Errorf("Action(%q) = (%v, %v), want non-nil item and no error", method, item, err)
		}
	}
	for _, path := range []string{"", "https://evil.test/x", "//evil.test/x", "javascript:alert(1)", `\\evil.test\\x`, "/x\r\nHost: evil"} {
		if _, err := Action("POST", path); err == nil {
			t.Errorf("Action(POST, %q) error = nil, want rejection", path)
		}
	}
	if _, err := Action("TRACE", "/x"); err == nil {
		t.Fatal("Action(TRACE) error = nil, want rejection")
	}
}

func TestNewAndWithStatus(t *testing.T) {
	for _, strategy := range []Strategy{InnerHTML, OuterHTML, Append, Prepend, Before, After, Remove} {
		f := fragment(t, "feed", strategy, "<safe>")
		body, err := render(context.Background(), &app.App{}, f)
		if err != nil {
			t.Fatal(err)
		}
		name, _ := strategy.String()
		if !strings.Contains(body, `target="#feed(`+name+`)"`) || !strings.Contains(body, "&lt;safe&gt;") {
			t.Errorf("render() = %q, want target %q and escaped text", body, name)
		}
	}
	for _, id := range []string{"", "bad id", "x) remove", "#feed", "a\" onload"} {
		if _, err := New(id, InnerHTML, h.Div()); err == nil {
			t.Errorf("New(%q) error = nil, want rejection", id)
		}
	}
	if _, err := New("feed", Strategy(0), h.Div()); err == nil {
		t.Fatal("New(invalid strategy) error = nil, want rejection")
	}
	if _, err := (Fragment{}).WithStatus(422); err == nil {
		t.Fatal("zero Fragment.WithStatus error = nil, want rejection")
	}
	for _, status := range []int{399, 600} {
		if _, err := fragment(t, "errors", InnerHTML, "invalid").WithStatus(status); err == nil {
			t.Errorf("WithStatus(%d) error = nil, want rejection", status)
		}
	}
	f, err := fragment(t, "errors", InnerHTML, "invalid").WithStatus(422)
	if err != nil {
		t.Fatal(err)
	}
	body, err := render(context.Background(), &app.App{}, f)
	if err != nil || !strings.Contains(body, `status="422"`) {
		t.Fatalf("render(validation) = (%q, %v), want fragment status 422", body, err)
	}
}

func TestIsRequest(t *testing.T) {
	for _, tc := range []struct {
		value string
		want  bool
	}{{"true", true}, {" TRUE ", true}, {"false", false}, {"1", false}, {"", false}} {
		r := httptest.NewRequest(http.MethodGet, "/", nil)
		r.Header.Set(requestHeader, tc.value)
		if got := IsRequest(r); got != tc.want {
			t.Errorf("IsRequest(%q) = %t, want %t", tc.value, got, tc.want)
		}
	}
	if IsRequest(nil) {
		t.Fatal("IsRequest(nil) = true, want false")
	}
}

func TestEmit(t *testing.T) {
	header := make(http.Header)
	if err := Emit(header, "feed:changed", 250*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	if got := header.Get("Emit"); got != "feed:changed; delay=250" {
		t.Errorf("Emit header = %q, want %q", got, "feed:changed; delay=250")
	}
	for _, tc := range []struct {
		signal string
		delay  time.Duration
	}{{"", 0}, {"bad;header", 0}, {"valid", -time.Second}, {"valid", time.Hour + time.Nanosecond}} {
		if err := Emit(header, tc.signal, tc.delay); err == nil {
			t.Errorf("Emit(%q, %v) error = nil, want rejection", tc.signal, tc.delay)
		}
	}
}

func TestWriteValidatesBeforeCommitAndSetsVaryAndStatus(t *testing.T) {
	w := httptest.NewRecorder()
	w.Header().Add("Vary", "Accept-Encoding")
	invalid := Fragment{}
	err := Write(context.Background(), w, &app.App{}, fragment(t, "feed", Append, "one"), invalid)
	if err == nil {
		t.Fatal("Write() error = nil, want invalid fragment error")
	}
	if w.Body.Len() != 0 || w.Header().Get("Content-Type") != "" {
		t.Fatalf("response was committed before validation: headers=%v body=%q", w.Header(), w.Body.String())
	}

	w = httptest.NewRecorder()
	w.Header().Add("Vary", "Accept-Encoding")
	f, err := fragment(t, "errors", InnerHTML, "invalid").WithStatus(422)
	if err != nil {
		t.Fatal(err)
	}
	if err := Write(context.Background(), w, &app.App{}, f); err != nil {
		t.Fatal(err)
	}
	if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), `status="422"`) {
		t.Errorf("HTTP status/body = (%d, %q), want 200 with fragment status 422", w.Code, w.Body.String())
	}
	if got := strings.Join(w.Header().Values("Vary"), ","); !strings.Contains(got, "Accept-Encoding") || strings.Count(got, requestHeader) != 1 {
		t.Errorf("Vary = %v, want preserved Accept-Encoding and added HTMLeX-Request", got)
	}
	if w.Header().Get("Cache-Control") != "private, no-store" || w.Header().Get("X-Content-Type-Options") != "nosniff" {
		t.Errorf("response safety headers = %v", w.Header())
	}
	w = httptest.NewRecorder()
	w.Header().Set("Emit", "feed:changed")
	if err := Write(context.Background(), w, &app.App{}, f); err != nil {
		t.Fatal(err)
	}
	if got := w.Header().Get("Emit"); got != "" {
		t.Errorf("validation response Emit = %q, want suppressed", got)
	}
}

func TestWriteCancellationBeforeCommit(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	w := httptest.NewRecorder()
	err := Write(ctx, w, &app.App{}, fragment(t, "feed", Append, "one"))
	if !errors.Is(err, context.Canceled) || w.Body.Len() != 0 || w.Header().Get("Content-Type") != "" {
		t.Fatalf("Write(cancelled) = %v, headers=%v body=%q", err, w.Header(), w.Body.String())
	}
}

func TestStreamFlushesOrderedCompleteFragments(t *testing.T) {
	w := httptest.NewRecorder()
	items := []Fragment{fragment(t, "feed", Append, "first"), fragment(t, "feed", Append, "second")}
	index := 0
	err := Stream(context.Background(), w, &app.App{}, func(context.Context) (Fragment, error) {
		if index == len(items) {
			return Fragment{}, io.EOF
		}
		f := items[index]
		index++
		return f, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	body := w.Body.String()
	first := strings.Index(body, "first")
	second := strings.Index(body, "second")
	if first < 0 || second <= first || strings.Count(body, "<fragment ") != 2 || !w.Flushed {
		t.Fatalf("Stream body/flush = (%q, %t), want two ordered complete flushed fragments", body, w.Flushed)
	}
}

func TestStreamFirstValidationAndCancellation(t *testing.T) {
	w := httptest.NewRecorder()
	err := Stream(context.Background(), w, &app.App{}, func(context.Context) (Fragment, error) {
		return Fragment{}, nil
	})
	if err == nil || w.Header().Get("Content-Type") != "" || w.Body.Len() != 0 {
		t.Fatalf("Stream(invalid first) = %v, headers=%v body=%q; want uncommitted validation failure", err, w.Header(), w.Body.String())
	}

	ctx, cancel := context.WithCancel(context.Background())
	w = httptest.NewRecorder()
	index := 0
	err = Stream(ctx, w, &app.App{}, func(context.Context) (Fragment, error) {
		index++
		if index == 1 {
			return fragment(t, "feed", Append, "first"), nil
		}
		cancel()
		return Fragment{}, context.Canceled
	})
	if !errors.Is(err, context.Canceled) || !w.Flushed || !strings.Contains(w.Body.String(), "first") {
		t.Fatalf("Stream(cancelled after first) = %v, flushed=%t body=%q", err, w.Flushed, w.Body.String())
	}
}
