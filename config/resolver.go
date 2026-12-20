package config

import (
	"errors"
	"fmt"
	"io"
	"os"
	"sort"
)

// Resolver reads secret references from the process environment or filesystem.
// Its configured per-value byte limit is immutable, so it is safe for
// concurrent use.
type Resolver struct {
	maxBytes int
}

// NewResolver returns an operating-system resolver with a positive per-value
// byte limit. Callers choose the limit explicitly to keep reads bounded.
func NewResolver(maxBytes int) (*Resolver, error) {
	if maxBytes <= 0 {
		return nil, errors.New("config: resolver.maxBytes: must be positive")
	}
	return &Resolver{maxBytes: maxBytes}, nil
}

// Resolve returns a referenced secret, or a field-safe error that never
// includes the secret value. File reads stop after MaxBytes plus one byte.
func (r *Resolver) Resolve(ref SecretRef) (string, error) {
	if r == nil || r.maxBytes <= 0 {
		return "", errors.New("config: resolver: invalid byte limit")
	}
	if _, err := parseSecretRef(ref.Source + ":" + ref.Name); err != nil {
		return "", errors.New("config: secret: invalid reference")
	}
	var value string
	switch ref.Source {
	case "env":
		v, ok := os.LookupEnv(ref.Name)
		if !ok || v == "" {
			return "", errors.New("config: secret: referenced value is missing")
		}
		if len(v) > r.maxBytes {
			return "", errors.New("config: secret: referenced value exceeds limit")
		}
		value = v
	case "file":
		f, err := os.Open(ref.Name)
		if err != nil {
			return "", errors.New("config: secret: referenced file is unavailable")
		}
		b, err := io.ReadAll(io.LimitReader(f, int64(r.maxBytes)+1))
		if err != nil {
			_ = f.Close() // Preserve the read failure; closing a read-only file cannot affect data.
			return "", errors.New("config: secret: referenced file could not be read")
		}
		if err := f.Close(); err != nil {
			return "", errors.New("config: secret: referenced file could not be read")
		}
		if len(b) > r.maxBytes {
			return "", errors.New("config: secret: referenced value exceeds limit")
		}
		if len(b) == 0 {
			return "", errors.New("config: secret: referenced value is missing")
		}
		value = string(b)
	default:
		return "", errors.New("config: secret: invalid source")
	}
	return value, nil
}

// ResolveSecrets resolves all named references in c. Results are returned in a
// fresh map. On failure the error names only the config field path.
func (r *Resolver) ResolveSecrets(c Config) (map[string]string, error) {
	if err := c.Validate(); err != nil {
		return nil, err
	}
	values := make(map[string]string, len(c.Secrets))
	names := make([]string, 0, len(c.Secrets))
	for name := range c.Secrets {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		ref := c.Secrets[name]
		value, err := r.Resolve(ref)
		if err != nil {
			return nil, fmt.Errorf("config: secrets.%s: resolution failed", name)
		}
		values[name] = value
	}
	return values, nil
}
