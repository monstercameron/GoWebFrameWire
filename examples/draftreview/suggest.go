package draftreview

import (
	"context"
	"errors"
	"strconv"
	"sync"

	"github.com/monstercameron/GoWebFrameWire/draft"
)

// ErrInvalidSuggestionRun reports missing dependencies or an invalid stream budget.
var ErrInvalidSuggestionRun = errors.New("invalid suggestion run")

// Drafter produces previews and one complete candidate for the editable fields.
// Implementations must honor cancellation and stop when emit returns an error.
type Drafter interface {
	Suggest(ctx context.Context, current Fields, emit func(string) error) (Fields, error)
}

// Validator checks a complete candidate on the trusted application side before
// it can be staged in the editor.
type Validator func(ctx context.Context, candidate Fields) error

// SuggestionRun owns one cancellable suggestion attempt. Preview delivery uses
// a bounded stream and applies backpressure to the drafter. The worker never
// mutates the UI-owned editor; call Wait and Discard on its UI owner. Wait is
// safe to call more than once after the run completes.
type SuggestionRun struct {
	cancel    context.CancelFunc
	editor    *Editor
	runID     uint64
	revision  uint64
	events    chan string
	done      chan struct{}
	ownerDone <-chan struct{}

	mu           sync.Mutex
	err          error
	candidate    Fields
	hasCandidate bool
	completed    bool
	discarded    bool
}

// StartSuggestion starts one suggestion against the editor's current revision.
// Only preview text is sent on Events. Wait stages a validated candidate after
// the producer and stream finish successfully; failures leave no candidate.
func StartSuggestion(
	ctx context.Context,
	e *Editor,
	drafter Drafter,
	validate Validator,
	limits draft.Limits,
) (*SuggestionRun, error) {
	if ctx == nil || e == nil || drafter == nil || validate == nil || limits.MaxChunks <= 0 || limits.MaxBytes <= 0 {
		return nil, ErrInvalidSuggestionRun
	}

	if err := ctx.Err(); err != nil {
		return nil, err
	}
	ownerDone := ctx.Done()
	runID, revision := e.BeginSuggestion()
	current := e.Fields()
	ctx, cancel := context.WithCancel(ctx)
	result := &SuggestionRun{
		ownerDone: ownerDone,
		cancel:    cancel,
		editor:    e,
		runID:     runID,
		revision:  revision,
		events:    make(chan string),
		done:      make(chan struct{}),
	}

	stream, err := draft.New("suggestion-"+strconv.FormatUint(runID, 10), revision, limits, func(ctx context.Context, emit func(value streamValue, bytes int) error) error {
		candidate, err := drafter.Suggest(ctx, current, func(preview string) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			return emit(streamValue{preview: preview}, len(preview))
		})
		if err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if int64(len(candidate.Title)) > limits.MaxBytes-int64(len(candidate.Body)) {
			return draft.ErrBudgetExceeded
		}
		if err := validate(ctx, candidate); err != nil {
			return err
		}
		return emit(streamValue{candidate: candidate, final: true}, len(candidate.Title)+len(candidate.Body))
	})
	if err != nil {
		cancel()
		return nil, err
	}

	e.stop = cancel
	go func() {
		defer close(result.events)
		defer close(result.done)
		defer cancel()

		var candidate Fields
		hasCandidate := false
		err := stream.Run(ctx, func(event draft.Event[streamValue]) error {
			if event.Value.final {
				candidate = event.Value.candidate
				hasCandidate = true
				return nil
			}
			select {
			case result.events <- event.Value.preview:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		})
		result.mu.Lock()
		result.err = err
		result.candidate = candidate
		result.hasCandidate = hasCandidate
		result.mu.Unlock()
	}()

	return result, nil
}

type streamValue struct {
	preview   string
	candidate Fields
	final     bool
}

// Cancel stops the owned run and asks its drafter to return promptly.
func (r *SuggestionRun) Cancel() {
	if r != nil {
		r.mu.Lock()
		r.discarded = true
		r.mu.Unlock()
		r.cancel()
	}
}

// Discard cancels the run and prevents its eventual result from being staged.
// Call it on the same UI owner that calls Editor methods.
func (r *SuggestionRun) Discard() {
	if r == nil {
		return
	}
	r.Cancel()
	if r.editor.latestRun == r.runID && r.editor.revision == r.revision {
		r.editor.DiscardSuggestion()
	}
}

// Events returns the preview-only stream. The channel closes when the run ends.
func (r *SuggestionRun) Events() <-chan string {
	if r == nil {
		return nil
	}
	return r.events
}

// Wait blocks until the run ends and returns its producer, validation, budget,
// cancellation, or stale-revision error. Drain Events or cancel before
// waiting, since a producer may be blocked sending a preview.
func (r *SuggestionRun) Wait() error {
	if r == nil {
		return ErrInvalidSuggestionRun
	}
	<-r.done
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.completed {
		return r.err
	}
	r.completed = true
	if r.editor.latestRun == r.runID {
		r.editor.stop = nil
	}
	if r.err == nil {
		select {
		case <-r.ownerDone:
			r.err = context.Canceled
		default:
			if r.discarded {
				r.err = context.Canceled
			} else if r.hasCandidate {
				r.err = r.editor.StageSuggestion(r.runID, r.revision, r.candidate)
			}
		}
	}
	if r.err != nil && r.editor.latestRun == r.runID {
		r.editor.awaiting = false
	}
	return r.err
}
