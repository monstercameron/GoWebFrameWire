//go:build !js || !wasm

package audit

import (
	"context"
	"log/slog"
	"strings"
)

// SlogSink writes allowlisted audit fields to an application-owned logger.
// The logger's handler and destination remain owned by the application.
type SlogSink struct {
	Logger *slog.Logger
}

// Record writes the server-declared operation, a safe request ID and a known
// outcome. Actor fields are intentionally omitted so credential-shaped values
// in caller identity data cannot be mistaken for safe log fields.
func (s SlogSink) Record(ctx context.Context, event Event) error {
	if ctx == nil {
		return context.Canceled
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	logger := s.Logger
	if logger == nil {
		logger = slog.Default()
	}
	attrs := []slog.Attr{
		slog.String("operation", safeField(event.Operation, 128)),
		slog.String("request_id", safeField(event.RequestID, 128)),
		slog.String("outcome", safeOutcome(event.Outcome)),
	}
	logger.LogAttrs(ctx, slog.LevelInfo, "security audit", attrs...)
	return nil
}

func safeOutcome(value string) string {
	switch value {
	case "attempt", "denied", "allowed", "completed", "failed":
		return value
	default:
		return "unknown"
	}
}

func safeField(value string, limit int) string {
	if value == "" || len(value) > limit || strings.ContainsAny(value, "\r\n\t") || strings.Contains(value, "Bearer ") || strings.Contains(value, "=") {
		return ""
	}
	for _, r := range value {
		if !((r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || strings.ContainsRune("-._:/", r)) {
			return ""
		}
	}
	return value
}

var _ Sink = SlogSink{}
