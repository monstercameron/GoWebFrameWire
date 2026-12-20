//go:build !js || !wasm

package console

import (
	"context"
	"strings"
	"testing"

	"github.com/monstercameron/GoWebFrameWerks/h"
	"github.com/monstercameron/GoWebFrameWerks/testkit"
	"github.com/monstercameron/GoWebFrameWire/examples/draftreview"
)

func TestSuggestionReviewHandlesNilEditor(t *testing.T) {
	dom := testkit.Mount(t, func(ctx context.Context) h.Node {
		return SuggestionReview(ctx, nil)
	})
	if got := dom.ByRole("status").Text(); got != "No draft editor is available." {
		t.Fatalf("nil editor status = %q, want unavailable message", got)
	}
}

func TestSuggestionReviewRendersAdversarialDiffAndAppliesUndoRedo(t *testing.T) {
	before := draftreview.Fields{
		Title: `Old <script>alert("title")</script> & "quoted"`,
		Body:  "Original </p><img src=x onerror=alert(1)>",
	}
	after := draftreview.Fields{
		Title: `New <svg onload=alert(2)> & "quoted"`,
		Body:  "Proposed </script><script>alert(3)</script>",
	}
	editor := draftreview.New(context.Background(), before)
	runID, baseRevision := editor.BeginSuggestion()
	if err := editor.StageSuggestion(runID, baseRevision, after); err != nil {
		t.Fatalf("StageSuggestion() error = %v", err)
	}

	dom := testkit.Mount(t, func(ctx context.Context) h.Node {
		return SuggestionReview(ctx, editor)
	})
	if got := len(dom.QueryAll("script, img, svg")); got != 0 {
		t.Fatalf("got %d injected elements, want none", got)
	}
	text := dom.QueryAll("section")[0].Text()
	for _, want := range []string{"Old <script>alert(\"title\")</script> & \"quoted\"", "New <svg onload=alert(2)> & \"quoted\"", "Original </p><img src=x onerror=alert(1)>", "Proposed </script><script>alert(3)</script>"} {
		if !strings.Contains(text, want) {
			t.Errorf("review text %q does not contain escaped field text %q", text, want)
		}
	}

	dom.ByRole("button", "Apply suggestion").Click()
	if got := editor.Fields(); got != after {
		t.Fatalf("fields after apply = %+v, want %+v", got, after)
	}
	if got := dom.QueryAll("section")[0].Text(); !strings.Contains(got, "Suggestion applied.") || !strings.Contains(got, after.Title) || !strings.Contains(got, after.Body) || strings.Contains(got, "Apply suggestion") {
		t.Fatalf("review after apply = %q, want current fields, result, and no suggestion controls", got)
	}
	dom.ByRole("button", "Undo").Click()
	if got := editor.Fields(); got != before {
		t.Fatalf("fields after undo = %+v, want %+v", got, before)
	}
	if got := dom.QueryAll("section")[0].Text(); !strings.Contains(got, "Last change undone.") || !strings.Contains(got, before.Title) || !strings.Contains(got, before.Body) {
		t.Fatalf("review after undo = %q, want restored current fields and result", got)
	}
	dom.ByRole("button", "Redo").Click()
	if got := editor.Fields(); got != after {
		t.Fatalf("fields after redo = %+v, want %+v", got, after)
	}
	if got := dom.QueryAll("section")[0].Text(); !strings.Contains(got, "Last change redone.") || !strings.Contains(got, after.Title) || !strings.Contains(got, after.Body) {
		t.Fatalf("review after redo = %q, want restored current fields and result", got)
	}
}

func TestSuggestionReviewCallbacksCannotActOnLaterSuggestion(t *testing.T) {
	initial := draftreview.Fields{Title: "Initial", Body: "Initial body"}
	editor := draftreview.New(context.Background(), initial)
	first, base := editor.BeginSuggestion()
	firstFields := draftreview.Fields{Title: "First", Body: "First body"}
	if err := editor.StageSuggestion(first, base, firstFields); err != nil {
		t.Fatalf("StageSuggestion(first) error = %v", err)
	}
	dom := testkit.Mount(t, func(ctx context.Context) h.Node {
		return SuggestionReview(ctx, editor)
	})
	apply := dom.ByRole("button", "Apply suggestion")

	editor.DiscardSuggestion()
	second, secondBase := editor.BeginSuggestion()
	secondFields := draftreview.Fields{Title: "Second", Body: "Second body"}
	if err := editor.StageSuggestion(second, secondBase, secondFields); err != nil {
		t.Fatalf("StageSuggestion(second) error = %v", err)
	}

	apply.Click()
	if got := editor.Fields(); got != initial {
		t.Fatalf("fields after stale apply = %+v, want %+v", got, initial)
	}
	if got, ok := editor.Suggestion(); !ok || got.Diff.After != secondFields {
		t.Fatalf("suggestion after stale apply = %+v, %t; want second suggestion", got, ok)
	}
	if got := dom.QueryAll("section")[0].Text(); !strings.Contains(got, "Suggestion is no longer current.") || !strings.Contains(got, "Second body") || !strings.Contains(got, "Apply suggestion") {
		t.Fatalf("review after stale apply = %q, want current second suggestion and stale result", got)
	}

	staleDiscardDOM := testkit.Mount(t, func(ctx context.Context) h.Node {
		return SuggestionReview(ctx, editor)
	})
	discard := staleDiscardDOM.ByRole("button", "Discard suggestion")
	third, thirdBase := editor.BeginSuggestion()
	thirdFields := draftreview.Fields{Title: "Third", Body: "Third body"}
	if err := editor.StageSuggestion(third, thirdBase, thirdFields); err != nil {
		t.Fatalf("StageSuggestion(third) error = %v", err)
	}
	discard.Click()
	if got, ok := editor.Suggestion(); !ok || got.Diff.After != thirdFields {
		t.Fatalf("suggestion after stale discard = %+v, %t; want third suggestion", got, ok)
	}
	if got := staleDiscardDOM.QueryAll("section")[0].Text(); !strings.Contains(got, "Suggestion is no longer current.") || !strings.Contains(got, "Third body") {
		t.Fatalf("review after stale discard = %q, want current third suggestion and stale result", got)
	}

	// A freshly rendered discard control is bound to the third candidate.
	newDOM := testkit.Mount(t, func(ctx context.Context) h.Node { return SuggestionReview(ctx, editor) })
	newDOM.ByRole("button", "Discard suggestion").Click()
	if _, ok := editor.Suggestion(); ok {
		t.Fatal("got staged suggestion after current discard, want none")
	}
	if got := newDOM.QueryAll("section")[0].Text(); !strings.Contains(got, "Suggestion discarded.") || strings.Contains(got, "Third body") {
		t.Fatalf("review after discard = %q, want empty suggestion state and result", got)
	}
}

func TestSuggestionReviewRendersWithoutCandidateAndDiscardsCurrent(t *testing.T) {
	editor := draftreview.New(context.Background(), draftreview.Fields{Title: "One", Body: "Body"})
	noCandidate := testkit.Mount(t, func(ctx context.Context) h.Node {
		return SuggestionReview(ctx, editor)
	})
	if got := noCandidate.QueryAll("section")[0].Text(); !strings.Contains(got, "There is no suggestion to review.") {
		t.Fatalf("empty state = %q, want no suggestion message", got)
	}

	runID, revision := editor.BeginSuggestion()
	if err := editor.StageSuggestion(runID, revision, draftreview.Fields{Title: "Two", Body: "Changed"}); err != nil {
		t.Fatalf("StageSuggestion() error = %v", err)
	}
	dom := testkit.Mount(t, func(ctx context.Context) h.Node {
		return SuggestionReview(ctx, editor)
	})
	dom.ByRole("button", "Discard suggestion").Click()
	if _, ok := editor.Suggestion(); ok {
		t.Fatal("got staged suggestion after discard, want none")
	}
	if got := dom.QueryAll("section")[0].Text(); !strings.Contains(got, "Suggestion discarded.") || !strings.Contains(got, "There is no suggestion to review.") {
		t.Fatalf("review after discard = %q, want empty state and action result", got)
	}
}
