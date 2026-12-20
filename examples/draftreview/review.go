// Package draftreview demonstrates a typed, local review flow for assistant
// suggestions. The app owns the editable fields and the publication boundary.
package draftreview

import (
	"context"
	"errors"
	"fmt"

	"github.com/monstercameron/GoWebFrameWerks/rx"
)

var (
	// ErrStale identifies a run, review or saved revision that no longer matches
	// the editor's current state.
	ErrStale = errors.New("stale draft revision")
	// ErrNotConfirmed identifies a publication or compensation without an
	// explicit user confirmation.
	ErrNotConfirmed = errors.New("explicit confirmation required")
	// ErrNoSuggestion identifies an attempt to apply when no suggestion is staged.
	ErrNoSuggestion = errors.New("no staged suggestion")
)

// Fields are the only draft fields this example permits an assistant to edit.
// Protected data such as author, visibility and revision is kept outside this
// type, so it cannot enter a suggestion through decoding or field assignment.
type Fields struct {
	Title string
	Body  string
}

// Diff contains the original and proposed values for the allowed fields.
type Diff struct {
	Before Fields
	After  Fields
}

// Suggestion is a complete candidate tied to the run and revision that
// produced it. Partial stream text is not represented as an applicable value.
type Suggestion struct {
	RunID        uint64
	BaseRevision uint64
	Diff         Diff
}

// Review is an immutable snapshot of the exact local revision the user
// inspected. It is required for publication and becomes stale after any edit.
type Review struct {
	Revision uint64
	Fields   Fields
}

// Saved identifies a published revision and its prior content. Restoring that
// content requires an explicit compensating operation.
type Saved struct {
	Revision uint64
	Prior    Fields
}

// Publisher is the app's domain boundary. Implementations must use revision
// checks and authorization on the server; this example does not infer either.
type Publisher interface {
	Publish(context.Context, Fields, uint64) (uint64, error)
	Compensate(context.Context, Fields, uint64) (uint64, error)
}

// Editor owns the current local fields, suggestion, review and undo history.
// Calls are intended to be serialized by the owning UI event loop.
type Editor struct {
	fields       Fields
	revision     uint64
	persisted    Fields
	persistedRev uint64
	hasPersisted bool
	latestRun    uint64
	awaiting     bool
	stop         context.CancelFunc
	suggestion   *Suggestion
	review       *Review
	saved        *Saved
	history      *rx.CommandHistory
}

// New creates an editor with app-owned fields and local reversible history.
func New(ctx context.Context, initial Fields) *Editor {
	return &Editor{fields: initial, history: rx.NewCommandHistory(ctx)}
}

// LoadSaved seeds the server revision and baseline returned by the app's
// authorized load. It is also the content used for an explicit compensation.
func (e *Editor) LoadSaved(revision uint64, fields Fields) {
	e.fields = fields
	e.revision++
	e.DiscardSuggestion()
	e.saved = nil
	e.history.Clear()
	e.persistedRev = revision
	e.persisted = fields
	e.hasPersisted = true
}

// Fields returns the current editable fields by value.
func (e *Editor) Fields() Fields { return e.fields }

// Revision returns the monotonically increasing local content revision.
func (e *Editor) Revision() uint64 { return e.revision }

// History returns the editor's local command history for undo and redo controls.
func (e *Editor) History() *rx.CommandHistory { return e.history }

// BeginSuggestion marks a new assistant run as the only run allowed to stage a
// candidate. Starting it discards any earlier candidate and reviewed snapshot.
func (e *Editor) BeginSuggestion() (runID, baseRevision uint64) {
	e.DiscardSuggestion()
	e.latestRun++
	e.awaiting = true
	return e.latestRun, e.revision
}

// StageSuggestion accepts only a complete result from the latest run, based on
// the unchanged editor revision. Late and stale results are discarded.
func (e *Editor) StageSuggestion(runID, baseRevision uint64, after Fields) error {
	if !e.awaiting || runID != e.latestRun || baseRevision != e.revision {
		return ErrStale
	}
	e.stop = nil
	e.awaiting = false
	e.suggestion = &Suggestion{
		RunID:        runID,
		BaseRevision: baseRevision,
		Diff:         Diff{Before: e.fields, After: after},
	}
	e.review = nil
	return nil
}

// Suggestion returns a copy of the staged diff, if one is available.
func (e *Editor) Suggestion() (Suggestion, bool) {
	if e.suggestion == nil {
		return Suggestion{}, false
	}
	return *e.suggestion, true
}

// DiscardSuggestion removes the candidate and any review derived from it.
func (e *Editor) DiscardSuggestion() {
	if e.stop != nil {
		e.stop()
		e.stop = nil
	}
	e.awaiting = false
	e.suggestion = nil
	e.review = nil
}

// Edit applies a direct human edit and invalidates any candidate or review
// based on the earlier revision.
func (e *Editor) Edit(after Fields) {
	before := e.fields
	e.history.Execute(rx.Command{
		Label: "Edit draft",
		Do:    func() { e.setFields(after) },
		Undo:  func() { e.setFields(before) },
	})
}

// ApplySuggestion applies the staged fields as one labelled undoable command.
// A stale candidate is rejected without changing the editor.
func (e *Editor) ApplySuggestion() error {
	s := e.suggestion
	if s == nil {
		return ErrNoSuggestion
	}
	if s.RunID != e.latestRun || s.BaseRevision != e.revision || s.Diff.Before != e.fields {
		e.DiscardSuggestion()
		return ErrStale
	}
	before, after := e.fields, s.Diff.After
	e.history.Group("Apply assistant suggestion", func() {
		e.history.Execute(rx.Command{
			Label: "Update title",
			Do:    func() { e.setTitle(after.Title) },
			Undo:  func() { e.setTitle(before.Title) },
		})
		e.history.Execute(rx.Command{
			Label: "Update body",
			Do:    func() { e.setBody(after.Body) },
			Undo:  func() { e.setBody(before.Body) },
		})
	})
	e.suggestion = nil
	e.review = nil
	return nil
}

// ReviewCurrent records the exact current revision for the user to inspect.
func (e *Editor) ReviewCurrent() Review {
	r := Review{Revision: e.revision, Fields: e.fields}
	e.review = &r
	return r
}

// Publish sends only a reviewed current revision after explicit confirmation.
// The server-side publisher remains responsible for authorization and its
// authoritative expected-revision check.
func (e *Editor) Publish(ctx context.Context, review Review, confirmed bool, publisher Publisher) (Saved, error) {
	if !confirmed {
		return Saved{}, ErrNotConfirmed
	}
	if e.review == nil || *e.review != review || review.Revision != e.revision || review.Fields != e.fields {
		return Saved{}, ErrStale
	}
	if !e.hasPersisted {
		return Saved{}, errors.New("saved baseline is required")
	}
	if publisher == nil {
		return Saved{}, errors.New("publisher is required")
	}
	savedRevision, err := publisher.Publish(ctx, review.Fields, e.persistedRev)
	if err != nil {
		return Saved{}, fmt.Errorf("publish reviewed draft: %w", err)
	}
	saved := Saved{Revision: savedRevision, Prior: e.persisted}
	e.saved = &saved
	e.persisted = review.Fields
	e.persistedRev = savedRevision
	e.history.Clear()
	e.DiscardSuggestion()
	return saved, nil
}

// CompensateSaved explicitly requests a new saved revision containing the
// prior fields. This is a separate server operation, never local Undo.
func (e *Editor) CompensateSaved(ctx context.Context, saved Saved, confirmed bool, publisher Publisher) (uint64, error) {
	if !confirmed {
		return 0, ErrNotConfirmed
	}
	if e.saved == nil || *e.saved != saved {
		return 0, ErrStale
	}
	if publisher == nil {
		return 0, errors.New("publisher is required")
	}
	revision, err := publisher.Compensate(ctx, saved.Prior, saved.Revision)
	if err != nil {
		return 0, fmt.Errorf("compensate saved draft: %w", err)
	}
	e.saved = nil
	e.persisted = saved.Prior
	e.persistedRev = revision
	// Keep unsaved local edits but invalidate decisions about the old baseline.
	e.revision++
	e.DiscardSuggestion()
	return revision, nil
}

func (e *Editor) setFields(fields Fields) {
	e.fields = fields
	e.revision++
	e.DiscardSuggestion()
}

func (e *Editor) setTitle(title string) {
	e.fields.Title = title
	e.revision++
	e.DiscardSuggestion()
}

func (e *Editor) setBody(body string) {
	e.fields.Body = body
	e.revision++
	e.DiscardSuggestion()
}
