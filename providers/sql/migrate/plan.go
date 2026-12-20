// Package migrate plans reviewed SQL migrations against an applied ledger.
package migrate

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"strings"
)

var (
	errInvalidVersion  = errors.New("migrate: versions must form a sequence from 1")
	errInvalidName     = errors.New("migrate: names must be unique valid identifiers")
	errEmptySQL        = errors.New("migrate: SQL statement is required")
	errDirty           = errors.New("migrate: dirty migration requires reconciliation")
	errLedgerOrder     = errors.New("migrate: applied ledger must be an ordered prefix")
	errNameChanged     = errors.New("migrate: applied migration name changed")
	errChecksumChanged = errors.New("migrate: applied migration checksum changed")
)

// Step is one reviewed, engine-specific migration statement.
//
// SQL is treated as opaque text. The caller is responsible for supplying
// exactly one reviewed statement in the selected engine's dialect.
type Step struct {
	Version int
	Name    string
	SQL     string
}

// Checksum returns the lowercase hexadecimal SHA-256 checksum of SQL text.
func (s Step) Checksum() string {
	sum := sha256.Sum256([]byte(s.SQL))
	return hex.EncodeToString(sum[:])
}

// Entry records an applied migration in the durable schema ledger.
type Entry struct {
	Version  int
	Name     string
	Checksum string
	Dirty    bool
}

// Plan validates the migration sequence and applied ledger, then returns a
// copy of the unapplied suffix. Applied entries must be an ordered prefix of
// steps, and a dirty entry must be reconciled before planning can continue.
func Plan(steps []Step, applied []Entry) ([]Step, error) {
	if len(applied) > len(steps) {
		return nil, errLedgerOrder
	}

	names := make(map[string]struct{}, len(steps))
	for i, step := range steps {
		if step.Version != i+1 {
			return nil, errInvalidVersion
		}
		if !validName(step.Name) {
			return nil, errInvalidName
		}
		if _, ok := names[step.Name]; ok {
			return nil, errInvalidName
		}
		names[step.Name] = struct{}{}
		if strings.TrimSpace(step.SQL) == "" {
			return nil, errEmptySQL
		}
	}

	for i, entry := range applied {
		if entry.Dirty {
			return nil, errDirty
		}
		if entry.Version != i+1 {
			return nil, errLedgerOrder
		}
		step := steps[i]
		if entry.Name != step.Name {
			return nil, errNameChanged
		}
		if entry.Checksum != step.Checksum() {
			return nil, errChecksumChanged
		}
	}

	pending := make([]Step, len(steps)-len(applied))
	copy(pending, steps[len(applied):])
	return pending, nil
}

func validName(name string) bool {
	if len(name) > 128 || name == "" || !isLetter(name[0]) {
		return false
	}
	for i := 1; i < len(name); i++ {
		c := name[i]
		if !isLetter(c) && (c < '0' || c > '9') && c != '_' {
			return false
		}
	}
	return true
}

func isLetter(c byte) bool {
	return c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z'
}
