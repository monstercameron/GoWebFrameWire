package authctx

import (
	"context"
	"testing"
)

func TestFromReturnsOnlyMatchingType(t *testing.T) {
	ctx := With(context.Background(), "verified")
	if got, ok := From[string](ctx); !ok || got != "verified" {
		t.Fatalf("From[string]() = (%q, %v), want verified value", got, ok)
	}
	if got, ok := From[int](ctx); ok || got != 0 {
		t.Fatalf("From[int]() = (%d, %v), want zero and false", got, ok)
	}
}
