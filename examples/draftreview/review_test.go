package draftreview

import (
	"context"
	"errors"
	"testing"
)

type fakePublisher struct {
	current      Fields
	revision     uint64
	publishCalls int
	revertCalls  int
}

func (p *fakePublisher) Publish(_ context.Context, fields Fields, expected uint64) (uint64, error) {
	if expected != p.revision {
		return 0, ErrStale
	}
	p.current = fields
	p.revision++
	p.publishCalls++
	return p.revision, nil
}

func (p *fakePublisher) Compensate(_ context.Context, fields Fields, expected uint64) (uint64, error) {
	if expected != p.revision {
		return 0, ErrStale
	}
	p.current = fields
	p.revision++
	p.revertCalls++
	return p.revision, nil
}

func TestSuggestionStagingRejectsLateAndStaleResults(t *testing.T) {
	initial := Fields{Title: "Hello", Body: "Original"}
	e := New(context.Background(), initial)
	runA, base := e.BeginSuggestion()
	runB, baseB := e.BeginSuggestion()

	if err := e.StageSuggestion(runA, base, Fields{Title: "Late", Body: "A"}); !errors.Is(err, ErrStale) {
		t.Fatalf("got error %v, want ErrStale", err)
	}
	if err := e.StageSuggestion(runB, baseB, Fields{Title: "Short", Body: "New"}); err != nil {
		t.Fatalf("StageSuggestion() error = %v", err)
	}

	e.Edit(Fields{Title: "Hello", Body: "Human edit"})
	if err := e.StageSuggestion(runB, baseB, Fields{Title: "Short", Body: "Overwritten"}); !errors.Is(err, ErrStale) {
		t.Fatalf("got error %v, want ErrStale after human edit", err)
	}
	if got, want := e.Fields(), (Fields{Title: "Hello", Body: "Human edit"}); got != want {
		t.Fatalf("got fields %+v, want %+v", got, want)
	}
	if _, ok := e.Suggestion(); ok {
		t.Fatal("got staged suggestion after stale result, want none")
	}
}

func TestLoadingSavedRevisionInvalidatesInFlightSuggestion(t *testing.T) {
	e := New(context.Background(), Fields{Title: "Old", Body: "Old body"})
	run, base := e.BeginSuggestion()
	loaded := Fields{Title: "Current", Body: "Current body"}
	e.LoadSaved(12, loaded)

	if err := e.StageSuggestion(run, base, Fields{Title: "Late", Body: "Late body"}); !errors.Is(err, ErrStale) {
		t.Fatalf("got error %v after loading saved revision, want ErrStale", err)
	}
	if got := e.Fields(); got != loaded {
		t.Fatalf("got fields %+v, want loaded fields %+v", got, loaded)
	}
}

func TestApplySuggestionIsOneUndoableCommandAndPreservesLaterEdits(t *testing.T) {
	initial := Fields{Title: "Hello", Body: "Original"}
	e := New(context.Background(), initial)
	run, base := e.BeginSuggestion()
	want := Fields{Title: "Short title", Body: "Short body"}
	if err := e.StageSuggestion(run, base, want); err != nil {
		t.Fatalf("StageSuggestion() error = %v", err)
	}
	diff, ok := e.Suggestion()
	if !ok || diff.Diff.Before != initial || diff.Diff.After != want {
		t.Fatalf("got staged diff %+v, %v; want before %+v after %+v", diff, ok, initial, want)
	}
	if err := e.ApplySuggestion(); err != nil {
		t.Fatalf("ApplySuggestion() error = %v", err)
	}
	if got := e.History().UndoLen(); got != 1 {
		t.Fatalf("got undo length %d, want 1 grouped command", got)
	}
	if got := e.Fields(); got != want {
		t.Fatalf("got fields %+v, want %+v", got, want)
	}

	e.Edit(Fields{Title: want.Title, Body: "Human edit after apply"})
	if !e.History().Undo() {
		t.Fatal("Undo() = false, want true")
	}
	if got, expected := e.Fields(), want; got != expected {
		t.Fatalf("got fields after undoing human edit %+v, want %+v", got, expected)
	}
	if !e.History().Undo() {
		t.Fatal("Undo() = false, want true for grouped suggestion")
	}
	if got := e.Fields(); got != initial {
		t.Fatalf("got fields after undo %+v, want %+v", got, initial)
	}
	if !e.History().Redo() || !e.History().Redo() {
		t.Fatal("Redo() returned false, want both edits restored")
	}
	if got, wantFinal := e.Fields(), (Fields{Title: want.Title, Body: "Human edit after apply"}); got != wantFinal {
		t.Fatalf("got fields after redo %+v, want %+v", got, wantFinal)
	}
}

func TestPublicationRequiresCurrentReviewedRevisionAndExplicitConfirmation(t *testing.T) {
	initial := Fields{Title: "Saved", Body: "Previous"}
	e := New(context.Background(), initial)
	e.LoadSaved(7, initial)
	pub := &fakePublisher{current: initial, revision: 7}

	run, base := e.BeginSuggestion()
	proposed := Fields{Title: "Reviewed", Body: "New content"}
	if err := e.StageSuggestion(run, base, proposed); err != nil {
		t.Fatalf("StageSuggestion() error = %v", err)
	}
	if err := e.ApplySuggestion(); err != nil {
		t.Fatalf("ApplySuggestion() error = %v", err)
	}
	review := e.ReviewCurrent()
	if _, err := e.Publish(context.Background(), review, false, pub); !errors.Is(err, ErrNotConfirmed) {
		t.Fatalf("got error %v, want ErrNotConfirmed", err)
	}
	if got := pub.publishCalls; got != 0 {
		t.Fatalf("got %d publish calls before confirmation, want 0", got)
	}

	e.Edit(Fields{Title: "Changed after review", Body: proposed.Body})
	if _, err := e.Publish(context.Background(), review, true, pub); !errors.Is(err, ErrStale) {
		t.Fatalf("got error %v, want ErrStale after review changed", err)
	}
	if got := pub.publishCalls; got != 0 {
		t.Fatalf("got %d publish calls for stale review, want 0", got)
	}

	review = e.ReviewCurrent()
	saved, err := e.Publish(context.Background(), review, true, pub)
	if err != nil {
		t.Fatalf("Publish() error = %v", err)
	}
	if got, want := pub.current, review.Fields; got != want {
		t.Fatalf("got published fields %+v, want %+v", got, want)
	}
	if got, want := saved.Prior, initial; got != want {
		t.Fatalf("got compensation fields %+v, want previous saved fields %+v", got, want)
	}
}

func TestSavedDraftCompensationIsExplicitAndRevisionChecked(t *testing.T) {
	initial := Fields{Title: "Original", Body: "Original body"}
	e := New(context.Background(), initial)
	e.LoadSaved(4, initial)
	pub := &fakePublisher{current: initial, revision: 4}
	e.Edit(Fields{Title: "Updated", Body: "Updated body"})
	review := e.ReviewCurrent()
	saved, err := e.Publish(context.Background(), review, true, pub)
	if err != nil {
		t.Fatalf("Publish() error = %v", err)
	}
	if _, err := e.CompensateSaved(context.Background(), saved, false, pub); !errors.Is(err, ErrNotConfirmed) {
		t.Fatalf("got error %v, want ErrNotConfirmed", err)
	}
	if got := pub.revertCalls; got != 0 {
		t.Fatalf("got %d compensations without confirmation, want 0", got)
	}

	priorReview := e.ReviewCurrent()
	revision, err := e.CompensateSaved(context.Background(), saved, true, pub)
	if err != nil {
		t.Fatalf("CompensateSaved() error = %v", err)
	}
	if _, err := e.Publish(t.Context(), priorReview, true, pub); !errors.Is(err, ErrStale) {
		t.Fatalf("publish after compensation got %v, want ErrStale", err)
	}
	if got := pub.current; got != initial {
		t.Fatalf("got compensated fields %+v, want %+v", got, initial)
	}
	if got, want := revision, uint64(6); got != want {
		t.Fatalf("got compensating revision %d, want %d", got, want)
	}
	if got := pub.revertCalls; got != 1 {
		t.Fatalf("got %d compensations, want 1", got)
	}
	if _, err := e.CompensateSaved(context.Background(), saved, true, pub); !errors.Is(err, ErrStale) {
		t.Fatalf("got error %v, want ErrStale on duplicate compensation", err)
	}
}

func TestDiscardAndDuplicateCallbacks(t *testing.T) {
	e := New(t.Context(), Fields{})
	old, base := e.BeginSuggestion()
	e.DiscardSuggestion()
	if err := e.StageSuggestion(old, base, Fields{Title: "late"}); !errors.Is(err, ErrStale) {
		t.Fatalf("discarded suggestion returned %v, want ErrStale", err)
	}
	current, revision := e.BeginSuggestion()
	if err := e.StageSuggestion(current, revision, Fields{Title: "keep"}); err != nil {
		t.Fatal(err)
	}
	if err := e.StageSuggestion(current, revision, Fields{Title: "duplicate"}); !errors.Is(err, ErrStale) {
		t.Fatalf("second result returned %v, want ErrStale", err)
	}
	got, ok := e.Suggestion()
	if !ok || got.Diff.After.Title != "keep" {
		t.Fatalf("staged result = %+v, want first result", got)
	}
}
