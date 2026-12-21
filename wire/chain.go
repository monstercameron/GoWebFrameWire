package wire

import "net/http"

// Chain wraps next with middleware in the order supplied. The first
// middleware receives requests first and runs its deferred work last. Each
// middleware must call its next handler at most once or respond and return.
// With no middleware, Chain returns next unchanged.
func Chain(next http.Handler, middleware ...func(http.Handler) http.Handler) http.Handler {
	for i := len(middleware) - 1; i >= 0; i-- {
		next = middleware[i](next)
	}
	return next
}
