//go:build !js || !wasm

package htmx

import (
	"context"
	"fmt"
	"net/http"

	"github.com/monstercameron/GoWebFrameWerks/app"
	"github.com/monstercameron/GoWebFrameWerks/h"
	"github.com/monstercameron/GoWebFrameWire/internal/fragmenthttp"
)

// Write renders a Werks node as an htmx HTML response.
// A 204 response has no body; a 422 remains a real validation status and must
// be opted into swapping by the pinned htmx client's response configuration.
func Write(ctx context.Context, w http.ResponseWriter, status int, node h.Node) error {
	if ctx == nil || w == nil || status < 200 || status > 599 {
		return errInvalidValue
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	Vary(w.Header())
	fragmenthttp.Private(w.Header())
	if status == http.StatusNoContent || status == http.StatusNotModified {
		w.WriteHeader(status)
		return nil
	}

	result, err := (&app.App{}).RenderFragment(ctx, node)
	if err != nil {
		return fmt.Errorf("render htmx response: %w", err)
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.WriteHeader(status)
	if _, err := w.Write([]byte(result.HTML)); err != nil {
		return fmt.Errorf("write htmx response: %w", err)
	}
	return nil
}
