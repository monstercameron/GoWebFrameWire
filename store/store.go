//go:build !js || !wasm

// Package store provides tenant-scoped, typed SQL reads and authenticated page cursors.
package store

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/monstercameron/GoWebFrameWerks/db"
)

var (
	// ErrNotFound means the scoped record does not exist.
	ErrNotFound = errors.New("store: record not found")
	// ErrInvalidCursor covers malformed, forged, expired, or scope-mismatched cursors.
	ErrInvalidCursor = errors.New("store: invalid cursor")
	// ErrInvalidArgument means a store configuration or request is invalid.
	ErrInvalidArgument = errors.New("store: invalid argument")
	// ErrStaleRevision means the current record revision differs from the expected revision.
	ErrStaleRevision = errors.New("store: stale revision")
)

// Scope identifies the tenant and authorization scope for a read. Principal must
// change when the caller's effective permissions change. Zero values are invalid.
type Scope struct {
	Tenant    string
	Principal string
}

// Revision is the application-managed monotonic version of a record.
type Revision uint64

// Record pairs an application-owned value with its current revision.
type Record[T any] struct {
	Value    T
	Revision Revision
}

// Cursor is an opaque authenticated continuation token. Treat it as untrusted input.
type Cursor string

// Page contains at most the requested number of records. Next is empty at the end.
type Page[T any] struct {
	Items []Record[T]
	Next  Cursor
}

// ReaderConfig describes tenant-filtered SQL queries. ReadSQL accepts tenant
// and key. ListSQL accepts tenant and fetch limit for the first page.
// ListAfterSQL accepts tenant, the values from AfterArgs, then the fetch limit.
// Order both lists by the same stable tuple with a unique tie-breaker.
// Position returns a JSON value consumed by AfterArgs. Cursors
// are signed but readable, so use non-sensitive scope and ordering values.
type ReaderConfig[T any] struct {
	QueryID      string
	Order        string
	ReadSQL      string
	ListSQL      string
	ListAfterSQL string
	MaxPage      int
	CursorTTL    time.Duration
	SigningKey   []byte
	Scan         func(db.Scanner) (Record[T], error)
	Position     func(T) ([]byte, error)
	AfterArgs    func([]byte) ([]any, error)
	Now          func() time.Time
}

// Reader executes typed reads using a caller-owned database/sql provider.
// It is safe for concurrent use when its callbacks are safe for concurrent use.
type Reader[T any] struct {
	q   db.Queryer
	cfg ReaderConfig[T]
}

// New validates and returns a reader. Signing keys must contain at least 32
// bytes. The caller retains ownership of the Queryer and key backing array.
func New[T any](q db.Queryer, cfg ReaderConfig[T]) (*Reader[T], error) {
	if q == nil || strings.TrimSpace(cfg.QueryID) == "" || strings.TrimSpace(cfg.Order) == "" ||
		strings.TrimSpace(cfg.ReadSQL) == "" || strings.TrimSpace(cfg.ListSQL) == "" ||
		strings.TrimSpace(cfg.ListAfterSQL) == "" || !utf8.ValidString(cfg.QueryID) || !utf8.ValidString(cfg.Order) ||
		cfg.MaxPage < 1 || cfg.MaxPage > 1000 || cfg.CursorTTL <= 0 || len(cfg.SigningKey) < 32 ||
		cfg.Scan == nil || cfg.Position == nil || cfg.AfterArgs == nil {
		return nil, ErrInvalidArgument
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	cfg.SigningKey = append([]byte(nil), cfg.SigningKey...)
	return &Reader[T]{q: q, cfg: cfg}, nil
}

// Read selects a record by tenant and key. The SQL must include both filters.
func (r *Reader[T]) Read(ctx context.Context, scope Scope, key string) (Record[T], error) {
	var zero Record[T]
	if err := validScope(scope); err != nil || strings.TrimSpace(key) == "" {
		return zero, ErrInvalidArgument
	}
	if ctx == nil {
		return zero, ErrInvalidArgument
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	record, err := r.cfg.Scan(r.q.QueryRowContext(ctx, r.cfg.ReadSQL, scope.Tenant, key))
	if errors.Is(err, sql.ErrNoRows) {
		return zero, ErrNotFound
	}
	if err != nil {
		return zero, fmt.Errorf("store: read record: %w", err)
	}
	return record, nil
}

// List reads a bounded keyset page. A supplied cursor is verified before SQL is run.
func (r *Reader[T]) List(ctx context.Context, scope Scope, after Cursor, limit int) (page Page[T], retErr error) {
	if err := validScope(scope); err != nil || ctx == nil || limit < 1 || limit > r.cfg.MaxPage {
		return Page[T]{}, ErrInvalidArgument
	}
	if err := ctx.Err(); err != nil {
		return Page[T]{}, err
	}
	var position []byte
	if after != "" {
		var err error
		position, err = r.verify(after, scope)
		if err != nil {
			return Page[T]{}, err
		}
	}
	query := r.cfg.ListSQL
	args := make([]any, 0, 2)
	args = append(args, scope.Tenant)
	if after != "" {
		query = r.cfg.ListAfterSQL
		values, err := r.cfg.AfterArgs(position)
		if err != nil {
			return Page[T]{}, fmt.Errorf("store: decode cursor position: %w", err)
		}
		args = append(args, values...)
	}
	args = append(args, limit+1)
	rows, err := r.q.QueryContext(ctx, query, args...)
	if err != nil {
		return Page[T]{}, fmt.Errorf("store: list records: %w", err)
	}
	defer func() {
		if err := rows.Close(); err != nil && retErr == nil {
			retErr = fmt.Errorf("store: close list rows: %w", err)
		}
	}()
	items := make([]Record[T], 0, limit)
	hasMore := false
	for rows.Next() {
		if err := ctx.Err(); err != nil {
			return Page[T]{}, err
		}
		item, err := r.cfg.Scan(rows)
		if err != nil {
			return Page[T]{}, fmt.Errorf("store: scan record: %w", err)
		}
		items = append(items, item)
		if len(items) > limit {
			hasMore = true
			items = items[:limit]
			break
		}
	}
	if err := rows.Err(); err != nil {
		return Page[T]{}, fmt.Errorf("store: list records: %w", err)
	}
	page = Page[T]{Items: items}
	if hasMore {
		position, err := r.cfg.Position(items[len(items)-1].Value)
		if err != nil {
			return Page[T]{}, fmt.Errorf("store: encode cursor position: %w", err)
		}
		page.Next, err = r.sign(scope, position)
		if err != nil {
			return Page[T]{}, err
		}
	}
	return page, nil
}

// CheckRevision returns ErrStaleRevision unless expected matches actual.
// Call it inside the application's write transaction before applying a write.
func CheckRevision(expected, actual Revision) error {
	if expected != actual {
		return ErrStaleRevision
	}
	return nil
}

type cursorClaims struct {
	Tenant    string          `json:"t"`
	Principal string          `json:"s"`
	Query     string          `json:"q"`
	Order     string          `json:"o"`
	Expires   int64           `json:"e"`
	Position  json.RawMessage `json:"p"`
}

func (r *Reader[T]) sign(scope Scope, position []byte) (Cursor, error) {
	claims := cursorClaims{Tenant: scope.Tenant, Principal: scope.Principal, Query: r.cfg.QueryID,
		Order: r.cfg.Order, Expires: r.cfg.Now().Add(r.cfg.CursorTTL).UnixNano(), Position: append(json.RawMessage(nil), position...)}
	payload, err := json.Marshal(claims)
	if err != nil {
		return "", fmt.Errorf("store: encode cursor: %w", err)
	}
	mac := hmac.New(sha256.New, r.cfg.SigningKey)
	_, _ = mac.Write(payload)
	token := base64.RawURLEncoding.EncodeToString(payload) + "." + base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
	if len(token) > 4096 || len(position) == 0 {
		return "", ErrInvalidCursor
	}
	return Cursor(token), nil
}

func (r *Reader[T]) verify(cursor Cursor, scope Scope) ([]byte, error) {
	if len(cursor) > 4096 || strings.ContainsAny(string(cursor), "\r\n") {
		return nil, ErrInvalidCursor
	}
	data, signature, ok := strings.Cut(string(cursor), ".")
	if !ok {
		return nil, ErrInvalidCursor
	}
	payload, err := base64.RawURLEncoding.Strict().DecodeString(data)
	if err != nil {
		return nil, ErrInvalidCursor
	}
	sig, err := base64.RawURLEncoding.Strict().DecodeString(signature)
	if err != nil {
		return nil, ErrInvalidCursor
	}
	mac := hmac.New(sha256.New, r.cfg.SigningKey)
	_, _ = mac.Write(payload)
	expected := mac.Sum(nil)
	if !hmac.Equal(sig, expected) {
		return nil, ErrInvalidCursor
	}
	var claims cursorClaims
	if err := json.Unmarshal(payload, &claims); err != nil || claims.Tenant != scope.Tenant ||
		claims.Principal != scope.Principal || claims.Query != r.cfg.QueryID || claims.Order != r.cfg.Order ||
		claims.Expires <= r.cfg.Now().UnixNano() || len(claims.Position) == 0 || !json.Valid(claims.Position) {
		return nil, ErrInvalidCursor
	}
	return append([]byte(nil), claims.Position...), nil
}

func validScope(scope Scope) error {
	if strings.TrimSpace(scope.Tenant) == "" || strings.TrimSpace(scope.Principal) == "" ||
		!utf8.ValidString(scope.Tenant) || !utf8.ValidString(scope.Principal) {
		return ErrInvalidArgument
	}
	return nil
}
