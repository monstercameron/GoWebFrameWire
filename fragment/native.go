//go:build !js || !wasm

// Package fragment renders isolated Werks subtrees as negotiated HTTP responses.
package fragment

import (
	"context"
	"errors"
	"net/http"

	"github.com/monstercameron/GoWebFrameWerks/app"
	"github.com/monstercameron/GoWebFrameWerks/h"
	"github.com/monstercameron/GoWebFrameWire/internal/fragmenthttp"
)

// Variant is the requested HTML representation, independent of authorization.
type Variant uint8

const (
	// Document is the ordinary full-page form or a history restoration.
	Document Variant = iota
	// HTMX is a plain HTML swap.
	HTMX
	// HTMLeX is a targeted fragment envelope.
	HTMLeX
)

// Negotiate selects a representation before the handler executes any action.
// It sets safe defaults on every variant of the same URL. Reject conflicting
// markers before parsing form fields or committing effects.
func Negotiate(header http.Header, r *http.Request) (Variant, error) {
	if header == nil || r == nil {
		return Document, errors.New("fragment: missing header or request")
	}
	fragmenthttp.Private(header)
	fragmenthttp.Vary(header, fragmenthttp.HX, fragmenthttp.Restore, fragmenthttp.HTMLeX)
	hx := fragmenthttp.Marked(r.Header, fragmenthttp.HX)
	ex := fragmenthttp.Marked(r.Header, fragmenthttp.HTMLeX)
	if hx && ex {
		return Document, errors.New("fragment: conflicting request markers")
	}
	switch {
	case fragmenthttp.Marked(r.Header, fragmenthttp.Restore):
		return Document, nil
	case ex:
		return HTMLeX, nil
	case hx:
		return HTMX, nil
	default:
		return Document, nil
	}
}

// View builds the node for one request. It should apply the same authorization
// and operation rules used by the document handler before returning the node.
type View func(context.Context, *http.Request) (h.Node, error)

// CSSURL maps CSS collected during fragment rendering to a preloaded stylesheet
// URL. Return an empty URL when the page already preloads the required CSS.
type CSSURL func(string) (string, error)

// Option configures a fragment handler.
type Option func(*handlerConfig) error

type handlerConfig struct {
	cssURL CSSURL
}

// WithCSSURL adds a Link preload hint for non-empty CSS returned by Werks.
func WithCSSURL(resolve CSSURL) Option {
	return func(cfg *handlerConfig) error {
		if resolve == nil {
			return errors.New("fragment CSS URL resolver is nil")
		}
		cfg.cssURL = resolve
		return nil
	}
}

// New selects a plain HTML fragment for HX-Request: true and delegates ordinary
// requests and history restores to document. For routes serving HTMLeX as
// well, use Negotiate with the individual writers. The request markers only
// select a representation; callers must enforce authorization in both paths.
// Responses vary on both markers and default to private, non-storable caching.
func New(werks *app.App, document http.Handler, view View, opts ...Option) (http.Handler, error) {
	if werks == nil {
		return nil, errors.New("fragment Werks app is nil")
	}
	if document == nil {
		return nil, errors.New("fragment document handler is nil")
	}
	if view == nil {
		return nil, errors.New("fragment view is nil")
	}
	cfg := handlerConfig{}
	for _, opt := range opts {
		if opt == nil {
			return nil, errors.New("fragment option is nil")
		}
		if err := opt(&cfg); err != nil {
			return nil, err
		}
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		variant, err := Negotiate(w.Header(), r)
		if err != nil {
			http.Error(w, "conflicting fragment markers", http.StatusBadRequest)
			return
		}
		if variant == HTMLeX {
			http.Error(w, "unsupported fragment representation", http.StatusNotAcceptable)
			return
		}
		if variant == Document {
			document.ServeHTTP(w, r)
			return
		}

		node, err := view(r.Context(), r)
		if err != nil {
			http.Error(w, "fragment rendering failed", http.StatusInternalServerError)
			return
		}
		result, err := werks.RenderFragment(r.Context(), node)
		if err != nil {
			http.Error(w, "fragment rendering failed", http.StatusInternalServerError)
			return
		}
		if cfg.cssURL != nil && result.CSS != "" {
			cssURL, err := cfg.cssURL(result.CSS)
			if err != nil || !validCSSURL(cssURL) {
				http.Error(w, "fragment rendering failed", http.StatusInternalServerError)
				return
			}
			if cssURL != "" {
				w.Header().Add("Link", "<"+cssURL+">; rel=preload; as=style")
			}
		}
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		if r.Method == http.MethodHead {
			return
		}
		if _, err := w.Write([]byte(result.HTML)); err != nil {
			return
		}
	}), nil
}

func validCSSURL(value string) bool {
	return value == "" || fragmenthttp.Path(value)
}
