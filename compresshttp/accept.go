//go:build !js || !wasm

package compresshttp

import "strings"

// acceptMedia maps lowercase exact media ranges to their q values, scaled by
// 1000. Wildcards are never recorded, so they can never be explicit.
type acceptMedia map[string]int

// parseAccept reads every Accept header line. Entries are case-insensitive, and
// parameters other than q are ignored. A malformed entry is skipped. A repeated
// exact range vetoes itself with q=0, which matches the Accept-Encoding rule
// for ambiguous lists.
func parseAccept(values []string) acceptMedia {
	accept := make(acceptMedia)
	for _, line := range values {
		for _, item := range strings.Split(line, ",") {
			fields := strings.Split(item, ";")
			rng := strings.ToLower(strings.TrimSpace(fields[0]))
			if !isExplicitRange(rng) {
				continue
			}
			weight, ok := acceptWeight(fields[1:])
			if !ok {
				continue
			}
			if _, seen := accept[rng]; seen {
				weight = 0
			}
			accept[rng] = weight
		}
	}
	return accept
}

// quality returns the explicit q of mediaType, or 0 when it is not listed.
// Parameters on mediaType are ignored.
func (a acceptMedia) quality(mediaType string) int {
	return a[mediaRangeKey(mediaType)]
}

// acceptWeight returns the q value from a media range's parameters. Parameters
// before q must be name=value pairs. Parameters after q are accept-extensions
// and are ignored.
func acceptWeight(params []string) (int, bool) {
	for _, param := range params {
		name, value, ok := strings.Cut(param, "=")
		if !ok || strings.TrimSpace(name) == "" {
			return 0, false
		}
		if strings.EqualFold(strings.TrimSpace(name), "q") {
			return parseQ(strings.TrimSpace(value))
		}
	}
	return 1000, true
}

// isExplicitRange reports whether rng is a concrete type/subtype with no
// wildcard and no internal whitespace.
func isExplicitRange(rng string) bool {
	typ, sub, ok := strings.Cut(rng, "/")
	return ok && typ != "" && sub != "" && !strings.ContainsAny(rng, "* ")
}

// mediaRangeKey returns the lowercase type/subtype of mediaType, without
// parameters.
func mediaRangeKey(mediaType string) string {
	key, _, _ := strings.Cut(mediaType, ";")
	return strings.ToLower(strings.TrimSpace(key))
}
