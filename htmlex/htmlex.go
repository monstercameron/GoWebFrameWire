// Package htmlex builds and writes responses for the HTMLeX 1.3 browser runtime.
package htmlex

import (
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/monstercameron/GoWebFrameWerks/h"
	"github.com/monstercameron/GoWebFrameWire/internal/fragmenthttp"
)

const requestHeader = fragmenthttp.HTMLeX

// Strategy is a browser-supported HTMLeX fragment update strategy.
type Strategy uint8

const (
	InnerHTML Strategy = iota + 1
	OuterHTML
	Append
	Prepend
	Before
	After
	Remove
)

// String returns the browser strategy name and whether it is supported.
func (s Strategy) String() (string, bool) {
	switch s {
	case InnerHTML:
		return "innerHTML", true
	case OuterHTML:
		return "outerHTML", true
	case Append:
		return "append", true
	case Prepend:
		return "prepend", true
	case Before:
		return "before", true
	case After:
		return "after", true
	case Remove:
		return "remove", true
	default:
		return "", false
	}
}

// Fragment is a validated, server-owned HTMLeX fragment. Its zero value is invalid.
type Fragment struct {
	target string
	node   h.Node
	status int
	valid  bool
}

// Action returns the HTMLeX verb attribute for a same-origin application path.
// Only GET, POST, PUT, PATCH and DELETE are supported by HTMLeX 1.3.
func Action(method, path string) (h.Item, error) {
	method = strings.ToUpper(strings.TrimSpace(method))
	if method != "GET" && method != "POST" && method != "PUT" && method != "PATCH" && method != "DELETE" {
		return nil, fmt.Errorf("htmlex: unsupported method %q", method)
	}
	if !fragmenthttp.Path(path) {
		return nil, fmt.Errorf("htmlex: path must be a same-origin absolute path")
	}
	return h.Attr(strings.ToLower(method), path), nil
}

// New builds a fragment for a stable HTML ID and a supported update strategy.
func New(id string, strategy Strategy, node h.Node) (Fragment, error) {
	if !fragmenthttp.ID(id) {
		return Fragment{}, fmt.Errorf("htmlex: invalid target ID %q", id)
	}
	name, ok := strategy.String()
	if !ok {
		return Fragment{}, fmt.Errorf("htmlex: invalid target strategy %d", strategy)
	}
	if node == nil {
		return Fragment{}, errors.New("htmlex: fragment node is nil")
	}
	return Fragment{target: "#" + id + "(" + name + ")", node: node, valid: true}, nil
}

// WithStatus returns a copy with a client-side fragment status in 400..599.
// HTMLeX 1.3 suppresses success effects for status-bearing error fragments.
func (f Fragment) WithStatus(status int) (Fragment, error) {
	if !f.valid {
		return Fragment{}, errors.New("htmlex: invalid fragment")
	}
	if status < 400 || status > 599 {
		return Fragment{}, fmt.Errorf("htmlex: fragment status %d is outside 400..599", status)
	}
	f.status = status
	return f, nil
}

// IsRequest reports whether the request opted into the HTMLeX 1.3 representation.
// This marker is a representation hint and must never be used as authorization.
func IsRequest(r *http.Request) bool {
	return r != nil && fragmenthttp.Marked(r.Header, requestHeader) && !fragmenthttp.Marked(r.Header, fragmenthttp.HX) && !fragmenthttp.Marked(r.Header, fragmenthttp.Restore)
}

// Emit sets the HTMLeX Emit response header after validating its signal and delay.
func Emit(header http.Header, signal string, delay time.Duration) error {
	if header == nil {
		return errors.New("htmlex: response header is nil")
	}
	if signal == "" || len(signal) > 128 {
		return errors.New("htmlex: invalid emit signal")
	}
	for _, c := range signal {
		if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == ':' || c == '_' || c == '-' || c == '.') {
			return errors.New("htmlex: invalid emit signal")
		}
	}
	if delay < 0 || delay > time.Hour {
		return errors.New("htmlex: emit delay is outside 0..1h")
	}
	value := signal
	if delay > 0 {
		value += "; delay=" + strconv.FormatInt(delay.Milliseconds(), 10)
	}
	header.Set("Emit", value)
	return nil
}
