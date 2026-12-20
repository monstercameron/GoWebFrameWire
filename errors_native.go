//go:build !js || !wasm

package wire

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"

	"github.com/monstercameron/GoWebFrameWerks/fwerr"
	"github.com/monstercameron/GoWebFrameWerks/rpc"
)

// ErrorMapper converts an application error into the public Werks RPC error
// envelope. Implementations must return only details safe for callers.
type ErrorMapper interface {
	Map(ctx context.Context, err error) *rpc.StatusError
}

// WithErrorMapper selects the per-server mapper used for protected route
// failures. The mapper must be safe for concurrent calls.
func WithErrorMapper(mapper ErrorMapper) Option {
	return func(c *config) error {
		if mapper == nil {
			return errors.New("wire: missing error mapper")
		}
		c.mapper = mapper
		return nil
	}
}

type fieldErrorSource interface {
	FieldErrors() map[string]string
}

type httpStatusSource interface {
	HTTPStatus() int
}

type responseHeaderSource interface {
	ResponseHeaders() http.Header
}

// statusError classifies err once and returns a detached, caller-safe Werks
// status. Internal errors never expose their underlying diagnostic text.
func (s *Server) statusError(ctx context.Context, err error) *rpc.StatusError {
	if err == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if s != nil && s.cfg.mapper != nil {
		if mapped := s.cfg.mapper.Map(ctx, err); mapped != nil {
			return normalizeStatusError(mapped)
		}
	}

	var status *rpc.StatusError
	if errors.As(err, &status) && status != nil {
		return normalizeStatusError(status)
	}

	if errors.Is(err, context.DeadlineExceeded) || errors.Is(ctx.Err(), context.DeadlineExceeded) {
		return &rpc.StatusError{Status: http.StatusGatewayTimeout, Code: "deadline_exceeded", Message: "request deadline exceeded"}
	}
	if errors.Is(err, context.Canceled) || errors.Is(ctx.Err(), context.Canceled) {
		return &rpc.StatusError{Status: http.StatusRequestTimeout, Code: "canceled", Message: "request canceled"}
	}

	statusCode := http.StatusInternalServerError
	var statusSource httpStatusSource
	if errors.As(err, &statusSource) && statusSource != nil {
		candidate := statusSource.HTTPStatus()
		if validErrorStatus(candidate) {
			statusCode = candidate
		}
	}

	fields := map[string]string(nil)
	var fieldSource fieldErrorSource
	if errors.As(err, &fieldSource) && fieldSource != nil {
		fields = cloneFields(fieldSource.FieldErrors())
		if len(fields) > 0 && statusCode == http.StatusInternalServerError {
			statusCode = http.StatusUnprocessableEntity
		}
	}

	status = statusForCode(statusCode, fields)

	if code := fwerr.CodeOf(err); code != "" {
		status.Code = code
	}
	return status
}

func statusForCode(status int, fields map[string]string) *rpc.StatusError {
	result := &rpc.StatusError{Status: status, Code: "internal", Message: "internal server error", Fields: fields}
	switch status {
	case http.StatusBadRequest:
		result.Code = "invalid_argument"
		result.Message = "invalid request"
	case http.StatusUnprocessableEntity:
		result.Code = "invalid_argument"
		result.Message = "validation failed"
	case http.StatusUnauthorized:
		result.Code = "unauthenticated"
		result.Message = "authentication required"
	case http.StatusForbidden:
		result.Code = "permission_denied"
		result.Message = "access denied"
	case http.StatusNotFound:
		result.Code = "not_found"
		result.Message = "resource not found"
	case http.StatusConflict:
		result.Code = "aborted"
		result.Message = "request conflicts with current state"
	case http.StatusPreconditionFailed:
		result.Code = "failed_precondition"
		result.Message = "request precondition failed"
	case http.StatusRequestEntityTooLarge:
		result.Code = "resource_exhausted"
		result.Message = "request payload is too large"
	case http.StatusUpgradeRequired:
		result.Code = "failed_precondition"
		result.Message = "client build is no longer supported"
	case http.StatusTooManyRequests:
		result.Code = "resource_exhausted"
		result.Message = "request limit exceeded"
	case http.StatusBadGateway, http.StatusServiceUnavailable:
		result.Code = "unavailable"
		result.Message = "service temporarily unavailable"
	case http.StatusGatewayTimeout:
		result.Code = "deadline_exceeded"
		result.Message = "upstream deadline exceeded"
	}
	if status < 500 && result.Code == "internal" {
		result.Code = "request_failed"
		result.Message = strings.ToLower(http.StatusText(status))
	}
	return result
}

// writeError writes one sanitized JSON response for a protected route.
func (s *Server) writeError(w http.ResponseWriter, r *http.Request, err error) {
	if err == nil || r == nil || r.Context().Err() != nil {
		return
	}
	status := s.statusError(r.Context(), err)
	if status == nil {
		return
	}

	copyResponseHeaders(w.Header(), err, status.Status)
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status.Status)
	if r.Method == http.MethodHead || status.Status == http.StatusNoContent || status.Status == http.StatusNotModified {
		return
	}
	body, marshalErr := json.Marshal(status)
	if marshalErr != nil {
		_, _ = w.Write([]byte(`{"status":500,"code":"internal","message":"internal server error"}`))
		return
	}
	_, _ = w.Write(body)
}

func normalizeStatusError(status *rpc.StatusError) *rpc.StatusError {
	out := &rpc.StatusError{
		Status:  status.Status,
		Code:    status.Code,
		Message: status.Message,
		Fields:  cloneFields(status.Fields),
	}
	if !validErrorStatus(out.Status) {
		out.Status = http.StatusInternalServerError
		out.Code = "internal"
		out.Message = "internal server error"
		out.Fields = nil
		return out
	}
	if out.Code == "" || out.Message == "" {
		out.Code = "internal"
		out.Message = "internal server error"
		out.Fields = nil
		if out.Status < 500 {
			out.Code = "request_failed"
			out.Message = http.StatusText(out.Status)
		}
	}
	return out
}

func validErrorStatus(status int) bool {
	return status >= http.StatusBadRequest && status <= 599
}

func cloneFields(fields map[string]string) map[string]string {
	if len(fields) == 0 {
		return nil
	}
	out := make(map[string]string, len(fields))
	for key, value := range fields {
		out[key] = value
	}
	return out
}

func copyResponseHeaders(dst http.Header, err error, status int) {
	var source responseHeaderSource
	if !errors.As(err, &source) || source == nil {
		return
	}
	for key, values := range source.ResponseHeaders() {
		canonical := http.CanonicalHeaderKey(key)
		switch canonical {
		case "Retry-After":
			if (status == http.StatusTooManyRequests || status == http.StatusServiceUnavailable || status == http.StatusGatewayTimeout) && safeHeaderValues(values) {
				dst[canonical] = append([]string(nil), values...)
			}
		case "Www-Authenticate":
			if status == http.StatusUnauthorized && safeHeaderValues(values) {
				dst[canonical] = append([]string(nil), values...)
			}
		case "X-Fw-Build", "X-Fw-Reload-Max":
			if status == http.StatusUpgradeRequired && safeHeaderValues(values) {
				dst[canonical] = append([]string(nil), values...)
			}
		}
	}
}

func safeHeaderValues(values []string) bool {
	for _, value := range values {
		if strings.ContainsAny(value, "\r\n") {
			return false
		}
		for _, char := range value {
			if char < 0x20 && char != '\t' || char == 0x7f {
				return false
			}
		}
	}
	return true
}
