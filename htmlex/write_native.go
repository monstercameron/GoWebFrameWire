//go:build !js || !wasm

package htmlex

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"

	"github.com/monstercameron/GoWebFrameWerks/app"
	"github.com/monstercameron/GoWebFrameWire/internal/fragmenthttp"
)

// Bound the encoded response in bytes. Even a single read containing every
// fragment must fit the default HTMLeX 1.3 character buffer.
const maxResponseBytes = 1 << 20

func render(ctx context.Context, renderer *app.App, f Fragment) (string, error) {
	if !f.valid || renderer == nil {
		return "", errors.New("htmlex: invalid fragment or renderer")
	}
	result, err := renderer.RenderFragment(ctx, f.node)
	if err != nil {
		return "", err
	}
	if len(result.HTML) > maxResponseBytes {
		return "", errors.New("htmlex: fragment exceeds 1 MiB")
	}
	// The browser scans for envelope delimiters before parsing the inner HTML.
	lower := strings.ToLower(result.HTML)
	if strings.Contains(lower, "<fragment") || strings.Contains(lower, "</fragment") {
		return "", errors.New("htmlex: nested fragment")
	}
	var b strings.Builder
	b.Grow(len(result.HTML) + len(f.target) + 48)
	b.WriteString(`<fragment target="`)
	b.WriteString(f.target)
	b.WriteByte('"')
	if f.status != 0 {
		b.WriteString(` status="`)
		b.WriteString(strconv.Itoa(f.status))
		b.WriteByte('"')
	}
	b.WriteByte('>')
	b.WriteString(result.HTML)
	b.WriteString("</fragment>")
	return b.String(), nil
}

func prepareHeader(header http.Header) {
	fragmenthttp.Vary(header, fragmenthttp.HX, fragmenthttp.Restore, requestHeader)
	fragmenthttp.Private(header)
	header.Set("Content-Type", "text/html; charset=utf-8")
}

// Write renders all fragments before committing an HTTP 200 response.
// Use WithStatus(422) for validation metadata on older clients.
func Write(ctx context.Context, w http.ResponseWriter, renderer *app.App, fragments ...Fragment) error {
	return writeBuffered(ctx, w, renderer, http.StatusOK, fragments)
}

// WriteValidation sends HTTP 422 to an explicitly opted-in HTMLeX 1.3 form.
// Every fragment must carry status 422. A request marker alone does not
// establish that the control supports validation responses.
func WriteValidation(ctx context.Context, w http.ResponseWriter, renderer *app.App, fragments ...Fragment) error {
	return writeBuffered(ctx, w, renderer, http.StatusUnprocessableEntity, fragments)
}

func writeBuffered(ctx context.Context, w http.ResponseWriter, renderer *app.App, status int, fragments []Fragment) error {
	if ctx == nil || w == nil || renderer == nil || len(fragments) == 0 {
		return errors.New("htmlex: context, response writer, renderer and fragments are required")
	}
	header := w.Header()
	if status == http.StatusUnprocessableEntity {
		header.Del("Emit")
	}
	var b strings.Builder
	for _, f := range fragments {
		if err := ctx.Err(); err != nil {
			return err
		}
		if status == http.StatusUnprocessableEntity && f.status != status {
			return errors.New("htmlex: validation requires status 422 on every fragment")
		}
		if f.status != 0 {
			header.Del("Emit")
		}
		part, err := render(ctx, renderer, f)
		if err != nil {
			return err
		}
		if len(part) > maxResponseBytes-b.Len() {
			return errors.New("htmlex: response exceeds 1 MiB")
		}
		b.WriteString(part)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	prepareHeader(header)
	w.WriteHeader(status)
	_, err := io.WriteString(w, b.String())
	return err
}

// Stream flushes one complete fragment at a time. Return io.EOF to finish.
// An empty stream sends 204. A failure after a flush leaves earlier swaps
// visible. Never replay a mutation to repair partial output.
func Stream(ctx context.Context, w http.ResponseWriter, renderer *app.App, next func(context.Context) (Fragment, error)) error {
	if ctx == nil || w == nil || renderer == nil || next == nil {
		return errors.New("htmlex: context, response writer, renderer and callback are required")
	}
	w.Header().Del("Emit")
	controller := http.NewResponseController(w)
	total := 0
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		f, err := next(ctx)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if errors.Is(err, io.EOF) {
			if total == 0 {
				prepareHeader(w.Header())
				w.WriteHeader(http.StatusNoContent)
			}
			return nil
		}
		if err != nil {
			return err
		}
		part, err := render(ctx, renderer, f)
		if err != nil {
			return err
		}
		if len(part) > maxResponseBytes-total {
			return errors.New("htmlex: response exceeds 1 MiB")
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if total == 0 {
			prepareHeader(w.Header())
			w.WriteHeader(http.StatusOK)
		}
		if _, err := io.WriteString(w, part); err != nil {
			return err
		}
		total += len(part)
		if err := controller.Flush(); err != nil {
			return err
		}
	}
}
