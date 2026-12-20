//go:build !js || !wasm

package wire

import (
	"context"
	"errors"
	"net/http"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/monstercameron/GoWebFrameWerks/app"
	"github.com/monstercameron/GoWebFrameWerks/rpc"
	"github.com/monstercameron/GoWebFrameWire/identity"
)

// Scope selects the verified caller dimension used to form a limit key.
type Scope uint8

const (
	// PerClient keys limits by the resolved network client.
	PerClient Scope = iota + 1
	// PerTenant keys limits by the verified tenant.
	PerTenant
	// PerSubject keys limits by tenant, issuer and verified subject.
	PerSubject
	// PerAgent extends the verified subject key with the client ID.
	PerAgent
)

// Quota atomically checks a shared quota key. Implementations must be safe for
// concurrent calls and return an error when the provider cannot decide.
type Quota interface {
	Allow(ctx context.Context, key string) (allowed bool, retryAfter time.Duration, err error)
}

type scopedRate struct {
	scope   Scope
	limiter *rpc.RateLimiter
}

type scopedQuota struct {
	scope    Scope
	provider Quota
}

type limitConfig struct {
	configured  bool
	rates       []scopedRate
	quotas      []scopedQuota
	concurrency *rpc.ConcurrencyLimiter
	timeout     time.Duration
}

// LimitOption configures admission limits for one operation.
type LimitOption func(*limitConfig) error

func (l limitConfig) validatePublic(audience string) error {
	if len(l.rates)+len(l.quotas) > 0 && audience == "" {
		return errors.New("wire: public caller limits require an application audience")
	}
	for _, rule := range l.rates {
		if rule.scope != PerClient {
			return errors.New("wire: public rate limits require PerClient")
		}
	}
	for _, rule := range l.quotas {
		if rule.scope != PerClient {
			return errors.New("wire: public quotas require PerClient")
		}
	}
	return nil
}

// WithLimits attaches rate, shared quota, concurrency and timeout policies to
// one declared operation. The operation must be non-zero and must not already
// have a limit configuration on this server.
func WithLimits(op identity.Operation, opts ...LimitOption) Option {
	return func(c *config) error {
		if op.Name() == "" {
			return errors.New("wire: limits require a valid operation")
		}
		if c.limits[op].configured {
			return errors.New("wire: duplicate operation limits")
		}
		var limits limitConfig
		for _, opt := range opts {
			if opt == nil {
				return errors.New("wire: missing limit option")
			}
			if err := opt(&limits); err != nil {
				return err
			}
		}
		limits.configured = true
		if c.limits == nil {
			c.limits = make(map[identity.Operation]limitConfig)
		}
		c.limits[op] = limits
		return nil
	}
}

// WithRate applies a local token bucket at the selected verified scope.
func WithRate(scope Scope, limiter *rpc.RateLimiter) LimitOption {
	return func(l *limitConfig) error {
		if !validScope(scope) || limiter == nil {
			return errors.New("wire: rate limit requires a valid scope and limiter")
		}
		for _, rule := range l.rates {
			if rule.scope == scope {
				return errors.New("wire: duplicate rate limit scope")
			}
		}
		l.rates = append(l.rates, scopedRate{scope: scope, limiter: limiter})
		return nil
	}
}

// WithQuota applies a shared atomic quota at the selected verified scope.
func WithQuota(scope Scope, provider Quota) LimitOption {
	return func(l *limitConfig) error {
		if !validScope(scope) || nilQuota(provider) {
			return errors.New("wire: quota requires a valid scope and provider")
		}
		for _, rule := range l.quotas {
			if rule.scope == scope {
				return errors.New("wire: duplicate quota scope")
			}
		}
		l.quotas = append(l.quotas, scopedQuota{scope: scope, provider: provider})
		return nil
	}
}

// A typed nil provider inside a Quota interface must fail at construction.
func nilQuota(q Quota) bool {
	v := reflect.ValueOf(q)
	switch v.Kind() {
	case reflect.Invalid:
		return true
	case reflect.Pointer, reflect.Func, reflect.Map, reflect.Chan, reflect.Slice:
		return v.IsNil()
	}
	return false
}

// WithConcurrency bounds simultaneous admitted work for this operation.
func WithConcurrency(limiter *rpc.ConcurrencyLimiter) LimitOption {
	return func(l *limitConfig) error {
		if limiter == nil || l.concurrency != nil {
			return errors.New("wire: missing or duplicate concurrency limiter")
		}
		l.concurrency = limiter
		return nil
	}
}

// WithTimeout sets a positive operation budget, including time spent waiting
// for concurrency capacity. An earlier parent deadline remains effective.
func WithTimeout(d time.Duration) LimitOption {
	return func(l *limitConfig) error {
		if d <= 0 || l.timeout != 0 {
			return errors.New("wire: timeout must be positive and configured once")
		}
		l.timeout = d
		return nil
	}
}

func validScope(scope Scope) bool {
	return scope >= PerClient && scope <= PerAgent
}

// admissionLimitError contains a safe public status and optional Retry-After.
type admissionLimitError struct {
	status int
	msg    string
	retry  time.Duration
}

func (e admissionLimitError) Error() string   { return e.msg }
func (e admissionLimitError) HTTPStatus() int { return e.status }
func (e admissionLimitError) ResponseHeaders() http.Header {
	if e.retry <= 0 {
		return nil
	}
	seconds := int64(1 + (e.retry-1)/time.Second)
	return http.Header{"Retry-After": {strconv.FormatInt(seconds, 10)}}
}

// acquire charges caller limits and reserves concurrency before dispatch. The
// returned release function is idempotent and should be deferred by the caller.
func (s *Server) acquire(ctx context.Context, op identity.Operation) (context.Context, func(), error) {
	if s == nil || s.idle == nil || op.Name() == "" {
		return nil, nil, errors.New("wire: limits unavailable")
	}
	limits, ok := s.cfg.limits[op]
	if !ok || !limits.configured {
		return ctx, func() {}, nil
	}
	if ctx == nil {
		return nil, nil, errors.New("wire: missing request context")
	}
	if len(limits.rates)+len(limits.quotas) > 0 && s.cfg.audience == "" {
		return nil, nil, admissionLimitError{status: http.StatusServiceUnavailable, msg: "request limits unavailable"}
	}
	budgetCtx := ctx
	cancel := func() {}
	if limits.timeout > 0 {
		budgetCtx, cancel = context.WithTimeout(ctx, limits.timeout)
	}
	fail := func(err error) (context.Context, func(), error) {
		cancel()
		return nil, nil, err
	}
	keys := make(map[Scope]string, len(limits.rates)+len(limits.quotas))
	keyFor := func(scope Scope) (string, error) {
		if key, exists := keys[scope]; exists {
			return key, nil
		}
		// A subject ID may equal an OAuth client ID or a tenant may look
		// like an IP address. Scope is a dimension of the key in its own right.
		parts := []string{s.cfg.audience, op.Name(), strconv.Itoa(int(scope))}
		switch scope {
		case PerClient:
			peer, found := app.PeerFrom(budgetCtx)
			if !found || !peer.Client.IsValid() {
				return "", errors.New("wire: verified client dimension unavailable")
			}
			parts = append(parts, peer.Client.String())
		case PerTenant, PerSubject, PerAgent:
			principal, found := identity.From(budgetCtx)
			if !found {
				return "", errors.New("wire: verified identity dimension unavailable")
			}
			if principal.Tenant == "" {
				return "", errors.New("wire: verified tenant dimension unavailable")
			}
			parts = append(parts, principal.Tenant)
			switch scope {
			case PerSubject:
				if principal.Issuer == "" || principal.Subject == "" {
					return "", errors.New("wire: verified subject dimension unavailable")
				}
				parts = append(parts, principal.Issuer, principal.Subject)
			case PerAgent:
				if principal.Issuer == "" || principal.Subject == "" || principal.ClientID == "" {
					return "", errors.New("wire: verified agent dimension unavailable")
				}
				parts = append(parts, principal.Issuer, principal.Subject, principal.ClientID)
			}
		default:
			return "", errors.New("wire: invalid limit scope")
		}
		key := encodeLimitKey(parts...)
		keys[scope] = key
		return key, nil
	}
	// A missing agent ID must not consume the tenant's last token.
	for _, rule := range limits.rates {
		if _, err := keyFor(rule.scope); err != nil {
			return fail(admissionLimitError{status: http.StatusServiceUnavailable, msg: "request limits unavailable"})
		}
	}
	for _, rule := range limits.quotas {
		if _, err := keyFor(rule.scope); err != nil {
			return fail(admissionLimitError{status: http.StatusServiceUnavailable, msg: "request limits unavailable"})
		}
	}
	for _, rule := range limits.rates {
		allowed, retryAfter := rule.limiter.Allow(keys[rule.scope])
		if !allowed {
			return fail(admissionLimitError{status: http.StatusTooManyRequests, msg: "request rate exceeded", retry: retryAfter})
		}
	}
	for _, rule := range limits.quotas {
		allowed, retryAfter, err := rule.provider.Allow(budgetCtx, keys[rule.scope])
		if budgetErr := budgetCtx.Err(); budgetErr != nil {
			return fail(budgetErr)
		}
		if err != nil {
			return fail(admissionLimitError{status: http.StatusServiceUnavailable, msg: "request quota unavailable"})
		}
		if !allowed {
			return fail(admissionLimitError{status: http.StatusTooManyRequests, msg: "request quota exceeded", retry: retryAfter})
		}
	}
	var releaseConcurrency func()
	if limits.concurrency != nil {
		var err error
		releaseConcurrency, err = limits.concurrency.Acquire(budgetCtx)
		if err != nil {
			var status interface{ HTTPStatus() int }
			if errors.As(err, &status) && status.HTTPStatus() == http.StatusServiceUnavailable {
				return fail(admissionLimitError{status: http.StatusServiceUnavailable, msg: "server capacity unavailable"})
			}
			return fail(err)
		}
	}
	var once sync.Once
	release := func() {
		once.Do(func() {
			if releaseConcurrency != nil {
				releaseConcurrency()
			}
			cancel()
		})
	}
	if err := budgetCtx.Err(); err != nil {
		release()
		return nil, nil, err
	}
	return budgetCtx, release, nil
}

func encodeLimitKey(parts ...string) string {
	var key strings.Builder
	for _, part := range parts {
		key.WriteString(strconv.Itoa(len(part)))
		key.WriteByte(':')
		key.WriteString(part)
		key.WriteByte('|')
	}
	return key.String()
}
