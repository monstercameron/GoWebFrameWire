// Package config decodes and validates Wire's small application configuration.
package config

import (
	"bytes"
	"encoding/json"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"
)

const maxDocumentBytes = 1 << 20

// Config contains settings consumed by an application-owned Wire server.
// Secret values are never stored here; Secrets contains references only.
type Config struct {
	DrainDelay time.Duration
	Secrets    map[string]SecretRef
}

// SecretRef identifies an environment variable or file that contains a secret.
type SecretRef struct {
	Source string
	Name   string
}

// Overrides contains explicit settings that take precedence over decoded JSON.
// A nil field leaves the corresponding JSON value unchanged.
type Overrides struct {
	DrainDelay *time.Duration
}

// Decode reads one strict JSON configuration document. It rejects inputs over
// one MiB, unknown or duplicate keys, case-conflicting keys, trailing data and
// invalid duration or secret reference values. The reader is not closed.
func Decode(r io.Reader) (Config, error) {
	return decode(r, nil)
}

// decode optionally records which settings were present before defaults.
// Presence matters when the manifest explicitly sets a duration to zero.
func decode(r io.Reader, report *Report) (Config, error) {
	if r == nil {
		return Config{}, errors.New("config: document: reader is nil")
	}
	b, err := io.ReadAll(io.LimitReader(r, maxDocumentBytes+1))
	if err != nil {
		return Config{}, fmt.Errorf("config: document: read failed: %w", err)
	}
	if len(b) > maxDocumentBytes {
		return Config{}, errors.New("config: document: exceeds 1048576 bytes")
	}
	if len(bytes.TrimSpace(b)) == 0 || bytes.TrimSpace(b)[0] != '{' {
		return Config{}, errors.New("config: document: expected an object")
	}
	if err := checkJSONKeys(b); err != nil {
		return Config{}, err
	}
	var fields map[string]json.RawMessage
	// Reject invalid Unicode before decoding a file reference. Substituting
	// replacement characters could make a reference resolve to another file.
	if err := jsonv2.Unmarshal(b, &fields); err != nil {
		return Config{}, errors.New("config: document: invalid configuration")
	}
	c := Config{Secrets: make(map[string]SecretRef)}
	if raw, ok := fields["drainDelay"]; ok {
		var value string
		if err := json.Unmarshal(raw, &value); err != nil {
			return Config{}, errors.New("config: drainDelay: must be a duration string")
		}
		d, err := time.ParseDuration(value)
		if err != nil || d < 0 {
			return Config{}, errors.New("config: drainDelay: invalid duration")
		}
		c.DrainDelay = d
		if report != nil {
			report.Source = "json"
		}
	}
	if raw, ok := fields["secrets"]; ok {
		var entries map[string]json.RawMessage
		if err := json.Unmarshal(raw, &entries); err != nil || entries == nil {
			return Config{}, errors.New("config: secrets: must be an object")
		}
		c.Secrets = make(map[string]SecretRef, len(entries))
		for name, rawValue := range entries {
			var value string
			if err := json.Unmarshal(rawValue, &value); err != nil {
				return Config{}, fmt.Errorf("config: secrets.%s: reference must be a string", safePath(name))
			}
			ref, err := parseSecretRef(value)
			if err != nil {
				return Config{}, fmt.Errorf("config: secrets.%s: invalid reference", safePath(name))
			}
			c.Secrets[name] = ref
		}
	}
	if err := c.Validate(); err != nil {
		return Config{}, err
	}
	return c, nil
}

// Validate checks configuration values and reference names without resolving
// or disclosing secret values.
func (c Config) Validate() error {
	if c.DrainDelay < 0 {
		return errors.New("config: drainDelay: must not be negative")
	}
	for name, ref := range c.Secrets {
		if !validName(name) {
			return fmt.Errorf("config: secrets.%s: invalid name", safePath(name))
		}
		if ref.Source == "env" {
			if !validEnvName(ref.Name) {
				return fmt.Errorf("config: secrets.%s: invalid reference", name)
			}
		} else if ref.Source != "file" || ref.Name == "" || len(ref.Name) > 4096 || strings.ContainsRune(ref.Name, '\x00') || strings.TrimSpace(ref.Name) != ref.Name {
			return fmt.Errorf("config: secrets.%s: invalid reference", name)
		}
	}
	return nil
}

// ApplyOverrides returns a validated copy of c with the supplied explicit
// overrides applied. The input map is copied so later caller changes do not
// mutate the returned configuration.
func (c Config) ApplyOverrides(o Overrides) (Config, error) {
	out := Config{DrainDelay: c.DrainDelay, Secrets: make(map[string]SecretRef, len(c.Secrets))}
	for k, v := range c.Secrets {
		out.Secrets[k] = v
	}
	if o.DrainDelay != nil {
		out.DrainDelay = *o.DrainDelay
	}
	if err := out.Validate(); err != nil {
		return Config{}, err
	}
	return out, nil
}

func parseSecretRef(s string) (SecretRef, error) {
	source, name, ok := strings.Cut(s, ":")
	if !ok || (source != "env" && source != "file") {
		return SecretRef{}, errors.New("invalid secret reference")
	}
	if source == "env" && !validEnvName(name) {
		return SecretRef{}, errors.New("invalid environment variable name")
	}
	if source == "file" && (strings.ContainsRune(name, '\x00') || strings.TrimSpace(name) != name || name == "" || len(name) > 4096) {
		return SecretRef{}, errors.New("invalid secret file path")
	}
	return SecretRef{Source: source, Name: name}, nil
}

func validEnvName(s string) bool {
	if s == "" || len(s) > 256 {
		return false
	}
	for i, r := range s {
		if !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r == '_' || i > 0 && r >= '0' && r <= '9') {
			return false
		}
	}
	return true
}

func validName(s string) bool {
	if s == "" || len(s) > 256 {
		return false
	}
	for _, r := range s {
		if !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '_' || r == '-' || r == '.' || r == '/' || r == '\\') {
			return false
		}
	}
	return true
}

func safePath(s string) string {
	if !validName(s) {
		return "<invalid>"
	}
	return s
}

func ensureEOF(dec *json.Decoder) error {
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		return errors.New("config: document: trailing data")
	}
	return nil
}

// checkJSONKeys checks duplicates and case conflicts before decoding. JSON
// object names are case-sensitive, while encoding/json struct matching is not.
func checkJSONKeys(b []byte) error {
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.UseNumber()
	if err := scanValue(dec, ""); err != nil {
		return err
	}
	return ensureEOF(dec)
}

func scanValue(dec *json.Decoder, path string) error {
	t, err := dec.Token()
	if err != nil {
		return errors.New("config: document: invalid JSON")
	}
	d, ok := t.(json.Delim)
	if !ok {
		return nil
	}
	// Only the root and its secrets map can contain child values. Reject
	// unexpected containers before descending into untrusted nested data.
	if d != '{' || path != "" && path != "secrets" {
		return errors.New("config: document: unexpected nested value")
	}
	seen := make(map[string]struct{})
	folded := make(map[string]string)
	for dec.More() {
		keyToken, err := dec.Token()
		if err != nil {
			return errors.New("config: document: invalid JSON")
		}
		key := keyToken.(string)
		if _, ok := seen[key]; ok {
			return fmt.Errorf("config: %s: duplicate key", objectPath(path, key))
		}
		seen[key] = struct{}{}
		lower := strings.ToLower(key)
		if prior, ok := folded[lower]; ok && prior != key {
			return fmt.Errorf("config: %s: case-conflicting key", objectPath(path, key))
		}
		folded[lower] = key
		if path == "" && key != "drainDelay" && key != "secrets" {
			return fmt.Errorf("config: %s: unknown field", safePath(key))
		}
		if err := scanValue(dec, objectPath(path, key)); err != nil {
			return err
		}
	}
	_, err = dec.Token()
	if err != nil {
		return errors.New("config: document: invalid JSON")
	}
	return nil
}

func objectPath(parent, key string) string {
	key = safePath(key)
	if parent == "" {
		return key
	}
	return parent + "." + key
}
