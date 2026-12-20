// Package console contains accessible operator and draft review components.
package console

import (
	"context"

	"github.com/monstercameron/GoWebFrameWerks/h"
	"github.com/monstercameron/GoWebFrameWerks/rx"
	"github.com/monstercameron/GoWebFrameWidgets/kit"
	"github.com/monstercameron/GoWebFrameWidgets/widgets"
	"github.com/monstercameron/GoWebFrameWire/examples/draftreview"
)

// SuggestionReview renders the current draft suggestion and local history
// controls. Apply and discard callbacks are tied to the suggestion rendered
// here, so a callback retained by the DOM cannot act on a later suggestion.
func SuggestionReview(ctx context.Context, editor *draftreview.Editor) h.Node {
	if editor == nil {
		return h.Section(h.Role("region"), h.Aria("label", "Draft suggestion review"),
			h.P(h.Role("status"), h.T("No draft editor is available.")))
	}

	refresh := rx.New(uint64(0))
	result := rx.New("")
	return h.Section(
		h.Role("region"),
		h.Aria("label", "Draft suggestion review"),
		h.H2(h.T("Review suggested changes")),
		h.P(h.Role("status"), h.Aria("live", "polite"), h.Text(result.Get)),
		h.Key(refresh.Get, func(ctx context.Context, _ uint64) h.Node {
			return reviewContents(ctx, editor, result, refresh)
		}),
	)
}

func reviewContents(ctx context.Context, editor *draftreview.Editor, result *rx.Signal[string], refresh *rx.Signal[uint64]) h.Node {
	fields := editor.Fields()
	items := []h.Item{
		h.H3(h.T("Current draft")),
		h.Dl(
			h.Dt(h.T("Title")), h.Dd(h.T(fields.Title)),
			h.Dt(h.T("Body")), h.Dd(h.T(fields.Body)),
		),
	}
	suggestion, hasSuggestion := editor.Suggestion()
	if !hasSuggestion {
		items = append(items, h.P(h.T("There is no suggestion to review.")))
	} else {
		items = append(items,
			fieldDiff(ctx, "Title", suggestion.Diff.Before.Title, suggestion.Diff.After.Title),
			fieldDiff(ctx, "Body", suggestion.Diff.Before.Body, suggestion.Diff.After.Body),
			h.Div(
				kit.Button(ctx, kit.ButtonOpts{Label: kit.Lit("Apply suggestion"), Variant: kit.Primary, OnClick: func() {
					if !currentSuggestion(editor, suggestion) {
						result.Set("Suggestion is no longer current.")
						refresh.Set(refresh.Peek() + 1)
						return
					}
					if err := editor.ApplySuggestion(); err != nil {
						result.Set("Could not apply the suggestion. Review the latest draft.")
						refresh.Set(refresh.Peek() + 1)
						return
					}
					result.Set("Suggestion applied.")
					refresh.Set(refresh.Peek() + 1)
				}}),
				kit.Button(ctx, kit.ButtonOpts{Label: kit.Lit("Discard suggestion"), Variant: kit.Secondary, OnClick: func() {
					if !currentSuggestion(editor, suggestion) {
						result.Set("Suggestion is no longer current.")
					} else {
						editor.DiscardSuggestion()
						result.Set("Suggestion discarded.")
					}
					refresh.Set(refresh.Peek() + 1)
				}})))
	}
	items = append(items, h.Div(
		kit.Button(ctx, kit.ButtonOpts{Label: kit.Lit("Undo"), Variant: kit.Outline, OnClick: func() {
			if editor.History().Undo() {
				result.Set("Last change undone.")
			} else {
				result.Set("There is no change to undo.")
			}
			refresh.Set(refresh.Peek() + 1)
		}}),
		kit.Button(ctx, kit.ButtonOpts{Label: kit.Lit("Redo"), Variant: kit.Outline, OnClick: func() {
			if editor.History().Redo() {
				result.Set("Last change redone.")
			} else {
				result.Set("There is no change to redo.")
			}
			refresh.Set(refresh.Peek() + 1)
		}})))
	return h.Div(items...)
}

func currentSuggestion(editor *draftreview.Editor, expected draftreview.Suggestion) bool {
	current, ok := editor.Suggestion()
	return ok && current == expected
}

func fieldDiff(ctx context.Context, label, before, after string) h.Node {
	return widgets.Card(ctx, widgets.CardOpts{
		Title: kit.Lit(label),
		Body: func(context.Context) h.Node {
			return h.Div(
				h.Div(h.H3(h.T("Original")), h.P(h.T(before))),
				h.Div(h.H3(h.T("Proposed")), h.P(h.T(after))),
			)
		},
	})
}
