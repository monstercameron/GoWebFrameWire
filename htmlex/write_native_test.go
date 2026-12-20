//go:build !js || !wasm

package htmlex

import (
	"context"
	"errors"
	"io"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/monstercameron/GoWebFrameWerks/app"
)

func TestValidationRequiresOnlyErrorFragments(t *testing.T) {
	renderer := &app.App{}
	valid := fragment(t, "posts", Append, "success")
	invalid, err := fragment(t, "errors", InnerHTML, "required").WithStatus(422)
	if err != nil {
		t.Fatal(err)
	}
	for _, parts := range [][]Fragment{nil, {valid}, {invalid, valid}} {
		w := httptest.NewRecorder()
		if err := WriteValidation(t.Context(), w, renderer, parts...); err == nil || w.Body.Len() != 0 || w.Header().Get("Content-Type") != "" {
			t.Fatalf("unexpected validation write %v, %v", err, w.Header())
		}
	}
	w := httptest.NewRecorder()
	w.Header().Set("Emit", "posted")
	if err := WriteValidation(t.Context(), w, renderer, invalid); err != nil {
		t.Fatal(err)
	}
	if w.Code != 422 || w.Header().Get("Emit") != "" || !strings.Contains(w.Body.String(), "required") {
		t.Fatalf("validation got %d %v %q", w.Code, w.Header(), w.Body.String())
	}
}

func TestResponseBudgetAndStreamEnd(t *testing.T) {
	renderer := &app.App{}
	large := fragment(t, "posts", Append, strings.Repeat("x", maxResponseBytes/2))
	w := httptest.NewRecorder()
	if err := Write(t.Context(), w, renderer, large, large); err == nil || w.Body.Len() != 0 {
		t.Fatalf("buffer overflow got %v and %d bytes", err, w.Body.Len())
	}
	calls := 0
	if err := Stream(t.Context(), w, renderer, func(context.Context) (Fragment, error) { calls++; return large, nil }); err == nil || calls != 2 || !w.Flushed || w.Body.Len() > maxResponseBytes {
		t.Fatalf("stream overflow got %v after %d callbacks, %d bytes", err, calls, w.Body.Len())
	}
	w = httptest.NewRecorder()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	next := func(context.Context) (Fragment, error) { calls++; return Fragment{}, io.EOF }
	if err := Stream(ctx, w, renderer, next); !errors.Is(err, context.Canceled) || calls != 2 {
		t.Fatalf("cancelled stream got %v after %d callbacks", err, calls)
	}
	if err := Stream(t.Context(), w, renderer, next); err != nil || w.Code != 204 || w.Body.Len() != 0 {
		t.Fatalf("empty stream got %v and %d", err, w.Code)
	}
}
