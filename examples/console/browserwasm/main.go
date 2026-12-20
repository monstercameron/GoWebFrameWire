//go:build js && wasm

// Command browserwasm mounts the console against the browser test's private mux.
package main

import (
	"context"
	"log"

	"github.com/monstercameron/GoWebFrameWerks/app"
	"github.com/monstercameron/GoWebFrameWerks/h"
	"github.com/monstercameron/GoWebFrameWerks/router"
	"github.com/monstercameron/GoWebFrameWire/examples/console"
	"github.com/monstercameron/GoWebFrameWire/examples/draftreview"
)

func main() {
	mux := router.New()
	mux.Handle("/", func(ctx context.Context, _ *router.Context) h.Node {
		editor := draftreview.New(ctx, draftreview.Fields{Title: "Original title", Body: "Before review"})
		run, revision := editor.BeginSuggestion()
		if err := editor.StageSuggestion(run, revision, draftreview.Fields{
			Title: "Reviewed title", Body: "<img src=x onerror=alert(1)>",
		}); err != nil {
			return h.P(h.T("Could not stage suggestion."))
		}
		status := console.LiveSnapshot(ctx, "feed-a")
		return h.Main(console.Dashboard(ctx, status.Get), console.SuggestionReview(ctx, editor))
	})
	if err := app.New(mux).Mount("#app"); err != nil {
		log.Print(err)
	}
}
