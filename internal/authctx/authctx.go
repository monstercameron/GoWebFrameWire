// Package authctx stores verified request values in context without exposing
// their construction through Wire's public packages.
package authctx

import "context"

type contextKey struct{}

// With returns a child of ctx containing p under the private authentication
// context key. Only packages inside this module can import authctx.
func With[T any](ctx context.Context, p T) context.Context {
	return context.WithValue(ctx, contextKey{}, p)
}

// From returns the value stored by With when it has type T.
func From[T any](ctx context.Context) (T, bool) {
	value, ok := ctx.Value(contextKey{}).(T)
	return value, ok
}
