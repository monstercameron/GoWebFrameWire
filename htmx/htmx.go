// Package htmx provides small HTTP and rendering helpers for htmx handlers.
// HX request headers are representation hints and never grant authority.
package htmx

import (
	"errors"
	"net/http"
	"strings"

	"github.com/monstercameron/GoWebFrameWerks/h"
	"github.com/monstercameron/GoWebFrameWire/internal/fragmenthttp"
)

// Swap names an htmx swap strategy.
type Swap uint8

const (
	// InnerHTML replaces the target's contents.
	InnerHTML Swap = iota + 1
	// OuterHTML replaces the target element.
	OuterHTML
	// BeforeEnd appends content inside the target.
	BeforeEnd
	// AfterBegin prepends content inside the target.
	AfterBegin
	// BeforeBegin inserts content before the target.
	BeforeBegin
	// AfterEnd inserts content after the target.
	AfterEnd
	// Delete removes the target.
	Delete
	// None performs no swap.
	None
)

var errInvalidValue = errors.New("invalid htmx value")

var swapNames = [...]string{"", "innerHTML", "outerHTML", "beforeend", "afterbegin", "beforebegin", "afterend", "delete", "none"}

// IsRequest reports whether the request asks for an htmx representation.
// History restoration is excluded so navigable handlers can serve a full page.
func IsRequest(r *http.Request) bool {
	return r != nil && fragmenthttp.Marked(r.Header, fragmenthttp.HX) && !IsHistoryRestore(r) && !fragmenthttp.Marked(r.Header, fragmenthttp.HTMLeX)
}

// IsHistoryRestore reports whether the browser is restoring an htmx history entry.
func IsHistoryRestore(r *http.Request) bool {
	return r != nil && fragmenthttp.Marked(r.Header, fragmenthttp.Restore)
}

// Action adds the htmx method attribute and a working native form fallback.
// Methods other than GET and POST fall back to POST when JavaScript is absent.
func Action(method, path string) (h.Item, error) {
	method = strings.ToLower(method)
	if !validMethod(method) || !fragmenthttp.Path(path) {
		return nil, errInvalidValue
	}
	fallback := method
	if fallback != "get" && fallback != "post" {
		fallback = "post"
	}
	return h.Items(
		h.Attr("hx-"+method, path),
		h.Action(path),
		h.Attr("method", fallback),
	), nil
}

// Target returns checked hx-target and hx-swap attributes for an element ID.
func Target(id string, swap Swap) ([]h.Item, error) {
	name, ok := swapName(swap)
	if !fragmenthttp.ID(id) || !ok {
		return nil, errInvalidValue
	}
	return []h.Item{h.Attr("hx-target", "#"+id), h.Attr("hx-swap", name)}, nil
}

// OutOfBand returns a checked hx-swap-oob attribute.
func OutOfBand(swap Swap) (h.Item, error) {
	name, ok := swapName(swap)
	if !ok {
		return nil, errInvalidValue
	}
	return h.Attr("hx-swap-oob", name), nil
}

// Retarget sets checked HX-Retarget and HX-Reswap response headers.
func Retarget(header http.Header, id string, swap Swap) error {
	name, ok := swapName(swap)
	if header == nil || !fragmenthttp.ID(id) || !ok {
		return errInvalidValue
	}
	header.Set("HX-Retarget", "#"+id)
	header.Set("HX-Reswap", name)
	return nil
}

// Trigger sets HX-Trigger to one validated event name.
func Trigger(header http.Header, event string) error {
	if header == nil || !validEvent(event) {
		return errInvalidValue
	}
	header.Set("HX-Trigger", event)
	return nil
}

// Redirect sets HX-Redirect to a same-origin absolute application path.
func Redirect(header http.Header, path string) error {
	if header == nil || !fragmenthttp.Path(path) {
		return errInvalidValue
	}
	header.Set("HX-Redirect", path)
	return nil
}

// Vary merges the request headers that select full-page and htmx variants.
// Call it on every response sharing a URL, including full-document responses.
func Vary(header http.Header) {
	fragmenthttp.Vary(header, fragmenthttp.HX, fragmenthttp.Restore, fragmenthttp.HTMLeX)
}

func validMethod(method string) bool {
	switch method {
	case "get", "post", "put", "patch", "delete":
		return true
	default:
		return false
	}
}

func validEvent(event string) bool {
	if event == "" || len(event) > 128 || !isAlpha(event[0]) {
		return false
	}
	for i := 1; i < len(event); i++ {
		c := event[i]
		if !isAlpha(c) && (c < '0' || c > '9') && c != '_' && c != '-' && c != ':' && c != '.' {
			return false
		}
	}
	return true
}

func isAlpha(c byte) bool {
	return c >= 'A' && c <= 'Z' || c >= 'a' && c <= 'z'
}

func swapName(swap Swap) (string, bool) {
	if swap < InnerHTML || int(swap) >= len(swapNames) {
		return "", false
	}
	return swapNames[swap], true
}
