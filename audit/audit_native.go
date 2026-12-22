//go:build !js || !wasm

// Package audit records a redacted acknowledgement before a protected effect.
// Sinks and effects remain owned by the application and may share its transaction.
package audit

import (
	"context"
	"errors"

	"github.com/monstercameron/GoWebFrameWerks/app"
	"github.com/monstercameron/GoWebFrameWerks/rpc"
	"github.com/monstercameron/GoWebFrameWire/identity"
	"github.com/monstercameron/GoWebFrameWire/internal/access"
)

// Sink acknowledges a safe audit event synchronously. Implementations may bind
// the write to an application-owned transaction; Record must return only after
// the event is accepted by that transaction or durable provider.
type Sink interface {
	Record(ctx context.Context, event Event) error
}

// Event contains only verified actor identifiers, a server-declared operation,
// an optional safe request ID, and the fact that the protected effect is about
// to be attempted. It deliberately has no payload or free-form detail field.
type Event struct {
	Operation string
	Issuer    string
	Subject   string
	Tenant    string
	ClientID  string
	RequestID string
	Outcome   string
}

// Before records an acknowledged attempt before invoking effect. Missing or
// invalid identity, cancellation, or sink failure prevents effect from running.
// Call Before after authorization. It does not decide access or record success.
// For transactional use, sink and effect should operate on the same
// application-owned transaction so the audit row and business change commit
// atomically. Before starts no goroutines and does not retry or log failures.
func Before(ctx context.Context, op identity.Operation, sink Sink, effect func(context.Context) error) error {
	if ctx == nil {
		return errors.New("audit: context is required")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if op.Name() == "" {
		return errors.New("audit: operation is required")
	}
	if sink == nil {
		return errors.New("audit: sink is required")
	}
	if effect == nil {
		return errors.New("audit: effect is required")
	}
	principal, ok := identity.From(ctx)
	if !ok || principal.Issuer == "" || principal.Subject == "" || principal.Tenant == "" || principal.Audience == "" {
		return identity.Unauthenticated().Err()
	}

	id := app.RequestIDFromContext(ctx)
	if !access.SafeRequestID(id) {
		id = ""
	}
	event := Event{
		Operation: op.Name(),
		Issuer:    principal.Issuer,
		Subject:   principal.Subject,
		Tenant:    principal.Tenant,
		ClientID:  principal.ClientID,
		RequestID: id,
		Outcome:   "attempt",
	}
	if err := sink.Record(ctx, event); err != nil {
		return recordError{cause: err}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if _, ok := identity.From(ctx); !ok {
		return identity.Unauthenticated().Err()
	}
	return effect(ctx)
}

// RecordDenied records a redacted denial without requiring an authenticated
// principal. It records verified actor fields when present and never records
// the request, credential, or policy error. A sink failure is returned.
func RecordDenied(ctx context.Context, op identity.Operation, sink Sink) error {
	if ctx == nil {
		return errors.New("audit: context is required")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if op.Name() == "" {
		return errors.New("audit: operation is required")
	}
	if sink == nil {
		return errors.New("audit: sink is required")
	}
	event := Event{Operation: op.Name(), Outcome: "denied"}
	if principal, ok := identity.From(ctx); ok {
		event.Issuer = principal.Issuer
		event.Subject = principal.Subject
		event.Tenant = principal.Tenant
		event.ClientID = principal.ClientID
	}
	if requestID := app.RequestIDFromContext(ctx); access.SafeRequestID(requestID) {
		event.RequestID = requestID
	}
	if err := sink.Record(ctx, event); err != nil {
		return recordError{cause: err}
	}
	return nil
}

type recordError struct {
	cause error
}

func (e recordError) Error() string { return "audit: required event was not acknowledged" }

// Keep provider details discoverable by errors.Is without exposing a
// provider's own StatusError, fields or headers to the RPC serializer.
func (e recordError) Is(target error) bool { return errors.Is(e.cause, target) }
func (e recordError) Unwrap() error {
	return &rpc.StatusError{Status: 503, Code: "unavailable", Message: "service temporarily unavailable"}
}
