package draftreview

import (
	"context"
	"errors"
	"testing"

	"github.com/monstercameron/GoWebFrameWire/draft"
)

type fakeDrafter func(context.Context, Fields, func(string) error) (Fields, error)

func (f fakeDrafter) Suggest(ctx context.Context, current Fields, emit func(string) error) (Fields, error) {
	return f(ctx, current, emit)
}

func receivePreview(t *testing.T, run *SuggestionRun, want string) {
	t.Helper()
	got, ok := <-run.Events()
	if !ok || got != want {
		t.Fatalf("preview = %q, %t; want %q, true", got, ok, want)
	}
}

func TestStartSuggestionStagesValidatedCandidateAndSupportsUndo(t *testing.T) {
	initial := Fields{Title: "Original title", Body: "Original body"}
	want := Fields{Title: "Short title", Body: "Short body"}
	e := New(context.Background(), initial)
	validated := false
	run, err := StartSuggestion(context.Background(), e, fakeDrafter(func(_ context.Context, current Fields, emit func(string) error) (Fields, error) {
		if current != initial {
			return Fields{}, errors.New("drafter received stale fields")
		}
		if err := emit("working"); err != nil {
			return Fields{}, err
		}
		return want, nil
	}), func(_ context.Context, got Fields) error {
		validated = got == want
		return nil
	}, draft.Limits{MaxChunks: 2, MaxBytes: int64(len("working") + len(want.Title) + len(want.Body))})
	if err != nil {
		t.Fatal(err)
	}
	receivePreview(t, run, "working")
	if err := run.Wait(); err != nil {
		t.Fatalf("Wait() error = %v", err)
	}
	if !validated {
		t.Fatal("validator did not receive the complete candidate")
	}
	suggestion, ok := e.Suggestion()
	if !ok || suggestion.Diff.After != want {
		t.Fatalf("staged suggestion = %+v, %t; want %+v", suggestion, ok, want)
	}
	if err := e.ApplySuggestion(); err != nil {
		t.Fatal(err)
	}
	if got := e.Fields(); got != want {
		t.Fatalf("fields after apply = %+v, want %+v", got, want)
	}
	if !e.History().Undo() {
		t.Fatal("Undo() = false, want true")
	}
	if got := e.Fields(); got != initial {
		t.Fatalf("fields after undo = %+v, want %+v", got, initial)
	}
}

func TestStartSuggestionCancellationDoesNotStage(t *testing.T) {
	e := New(context.Background(), Fields{Title: "Original", Body: "Body"})
	started := make(chan struct{})
	run, err := StartSuggestion(context.Background(), e, fakeDrafter(func(ctx context.Context, _ Fields, emit func(string) error) (Fields, error) {
		close(started)
		if err := emit("preview"); err != nil {
			return Fields{}, err
		}
		<-ctx.Done()
		return Fields{Title: "Late", Body: "Candidate"}, nil
	}), func(context.Context, Fields) error { return nil }, draft.Limits{MaxChunks: 2, MaxBytes: 100})
	if err != nil {
		t.Fatal(err)
	}
	<-started
	receivePreview(t, run, "preview")
	run.Cancel()
	if err := run.Wait(); !errors.Is(err, context.Canceled) {
		t.Fatalf("Wait() error = %v, want context.Canceled", err)
	}
	if _, ok := e.Suggestion(); ok {
		t.Fatal("got staged suggestion after cancellation")
	}
}

func TestInterruptedSuggestionDoesNotStartAnotherPaidRun(t *testing.T) {
	e := New(context.Background(), Fields{Title: "Original", Body: "Body"})
	starts := 0
	run, err := StartSuggestion(context.Background(), e, fakeDrafter(func(ctx context.Context, _ Fields, emit func(string) error) (Fields, error) {
		starts++
		if err := emit("first chunk"); err != nil {
			return Fields{}, err
		}
		<-ctx.Done()
		return Fields{}, ctx.Err()
	}), func(context.Context, Fields) error { return nil }, draft.Limits{MaxChunks: 2, MaxBytes: 100})
	if err != nil {
		t.Fatal(err)
	}
	receivePreview(t, run, "first chunk")
	// Model a lost preview connection: cancel the owner-scoped attempt and wait
	// for its producer. Re-reading the completed run cannot restart the drafter.
	run.Cancel()
	for range 2 {
		if err := run.Wait(); !errors.Is(err, context.Canceled) {
			t.Fatalf("Wait() error = %v, want context.Canceled", err)
		}
	}
	if starts != 1 {
		t.Fatalf("drafter starts = %d, want one paid attempt", starts)
	}
	if _, ok := e.Suggestion(); ok {
		t.Fatal("interrupted run staged a suggestion")
	}
}

func TestDiscardDuringSuggestionPreventsLateStaging(t *testing.T) {
	e := New(context.Background(), Fields{Title: "Original", Body: "Body"})
	started := make(chan struct{})
	run, err := StartSuggestion(context.Background(), e, fakeDrafter(func(ctx context.Context, _ Fields, emit func(string) error) (Fields, error) {
		close(started)
		if err := emit("preview"); err != nil {
			return Fields{}, err
		}
		<-ctx.Done()
		return Fields{Title: "Late", Body: "Candidate"}, nil
	}), func(context.Context, Fields) error { return nil }, draft.Limits{MaxChunks: 2, MaxBytes: 100})
	if err != nil {
		t.Fatal(err)
	}
	<-started
	receivePreview(t, run, "preview")
	run.Discard()
	if err := run.Wait(); !errors.Is(err, context.Canceled) {
		t.Fatalf("Wait() error = %v, want context.Canceled", err)
	}
	if _, ok := e.Suggestion(); ok {
		t.Fatal("got staged suggestion after discard")
	}
}

func TestStartSuggestionRejectsLateAndOversizedResults(t *testing.T) {
	t.Run("late after edit", func(t *testing.T) {
		e := New(context.Background(), Fields{Title: "Original", Body: "Body"})
		release := make(chan struct{})
		started := make(chan struct{})
		run, err := StartSuggestion(context.Background(), e, fakeDrafter(func(_ context.Context, _ Fields, _ func(string) error) (Fields, error) {
			close(started)
			<-release
			return Fields{Title: "Late", Body: "Candidate"}, nil
		}), func(context.Context, Fields) error { return nil }, draft.Limits{MaxChunks: 1, MaxBytes: 100})
		if err != nil {
			t.Fatal(err)
		}
		<-started
		e.Edit(Fields{Title: "Human", Body: "Edited"})
		close(release)
		if err := run.Wait(); !errors.Is(err, context.Canceled) {
			t.Fatalf("Wait() error = %v, want cancellation on human edit", err)
		}
		if got, want := e.Fields(), (Fields{Title: "Human", Body: "Edited"}); got != want {
			t.Fatalf("fields = %+v, want %+v", got, want)
		}
		if _, ok := e.Suggestion(); ok {
			t.Fatal("got staged late suggestion")
		}
	})

	t.Run("preview byte budget", func(t *testing.T) {
		e := New(context.Background(), Fields{})
		run, err := StartSuggestion(context.Background(), e, fakeDrafter(func(_ context.Context, _ Fields, emit func(string) error) (Fields, error) {
			_ = emit("12345") // Deliberately ignore producer callback failure.
			return Fields{Title: "x", Body: "y"}, nil
		}), func(context.Context, Fields) error { return nil }, draft.Limits{MaxChunks: 2, MaxBytes: 4})
		if err != nil {
			t.Fatal(err)
		}
		if err := run.Wait(); !errors.Is(err, draft.ErrBudgetExceeded) {
			t.Fatalf("Wait() error = %v, want draft.ErrBudgetExceeded", err)
		}
		if _, ok := e.Suggestion(); ok {
			t.Fatal("got staged suggestion after oversized preview")
		}
	})

	t.Run("final byte budget", func(t *testing.T) {
		e := New(context.Background(), Fields{})
		run, err := StartSuggestion(context.Background(), e, fakeDrafter(func(context.Context, Fields, func(string) error) (Fields, error) {
			return Fields{Title: "title", Body: "body"}, nil
		}), func(context.Context, Fields) error { return nil }, draft.Limits{MaxChunks: 1, MaxBytes: 8})
		if err != nil {
			t.Fatal(err)
		}
		if err := run.Wait(); !errors.Is(err, draft.ErrBudgetExceeded) {
			t.Fatalf("Wait() error = %v, want draft.ErrBudgetExceeded", err)
		}
		if _, ok := e.Suggestion(); ok {
			t.Fatal("got staged suggestion after oversized final candidate")
		}
	})
}

func TestStartSuggestionValidatesBeforeStaging(t *testing.T) {
	validationErr := errors.New("invalid title")
	e := New(context.Background(), Fields{Title: "Original", Body: "Body"})
	run, err := StartSuggestion(context.Background(), e, fakeDrafter(func(context.Context, Fields, func(string) error) (Fields, error) {
		return Fields{Title: "Bad", Body: "Candidate"}, nil
	}), func(context.Context, Fields) error { return validationErr }, draft.Limits{MaxChunks: 1, MaxBytes: 100})
	if err != nil {
		t.Fatal(err)
	}
	if err := run.Wait(); !errors.Is(err, validationErr) {
		t.Fatalf("Wait() error = %v, want validation error", err)
	}
	if _, ok := e.Suggestion(); ok {
		t.Fatal("got staged unvalidated suggestion")
	}
}

func TestSupersededRunCannotDiscardNewerSuggestion(t *testing.T) {
	e := New(t.Context(), Fields{})
	start := func(title string) *SuggestionRun {
		t.Helper()
		run, err := StartSuggestion(t.Context(), e, fakeDrafter(func(context.Context, Fields, func(string) error) (Fields, error) {
			return Fields{Title: title}, nil
		}), func(context.Context, Fields) error { return nil }, draft.Limits{MaxChunks: 1, MaxBytes: 64})
		if err != nil {
			t.Fatal(err)
		}
		return run
	}
	old := start("old")
	newer := start("new")
	if err := newer.Wait(); err != nil {
		t.Fatal(err)
	}
	old.Discard()
	if err := old.Wait(); err != nil && !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if got, ok := e.Suggestion(); !ok || got.Diff.After.Title != "new" {
		t.Fatalf("staged result = %+v, want new", got)
	}
}

func TestCancelBetweenCompletionAndReview(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	e := New(ctx, Fields{})
	run, err := StartSuggestion(ctx, e, fakeDrafter(func(context.Context, Fields, func(string) error) (Fields, error) {
		return Fields{Title: "late"}, nil
	}), func(context.Context, Fields) error { return nil }, draft.Limits{MaxChunks: 1, MaxBytes: 64})
	if err != nil {
		t.Fatal(err)
	}
	for range run.Events() {
	}
	cancel()
	if err := run.Wait(); !errors.Is(err, context.Canceled) {
		t.Fatalf("Wait got %v, want cancellation", err)
	}
	if _, ok := e.Suggestion(); ok {
		t.Fatal("staged a result after the owner closed")
	}
}
