//go:build !js || !wasm

package wiretest

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"sort"
	"strings"

	"github.com/monstercameron/GoWebFrameWire/store"
)

// ReaderRecord is one immutable, scoped record installed in a MemoryReader.
type ReaderRecord[T any] struct {
	Scope  store.Scope
	Key    string
	Record store.Record[T]
}

// MemoryReader is a deterministic, immutable test fixture implementing the
// read contract used by store.Reader. It does not model SQL or durable storage.
type MemoryReader[T any] struct {
	records []ReaderRecord[T]
	maxPage int
}

type memoryCursor struct {
	Tenant    string `json:"t"`
	Principal string `json:"p"`
	Offset    int    `json:"o"`
}

// NewMemoryReader copies and orders records for deterministic bounded pages.
// Records and values are treated as immutable after construction. Duplicate
// keys within a tenant and principal are rejected.
func NewMemoryReader[T any](records []ReaderRecord[T], maxPage int) (*MemoryReader[T], error) {
	if maxPage < 1 || maxPage > 1000 {
		return nil, store.ErrInvalidArgument
	}
	items := append([]ReaderRecord[T](nil), records...)
	for _, item := range items {
		if strings.TrimSpace(item.Scope.Tenant) == "" || strings.TrimSpace(item.Scope.Principal) == "" || strings.TrimSpace(item.Key) == "" {
			return nil, store.ErrInvalidArgument
		}
	}
	sort.Slice(items, func(i, j int) bool {
		if items[i].Scope.Tenant != items[j].Scope.Tenant {
			return items[i].Scope.Tenant < items[j].Scope.Tenant
		}
		if items[i].Scope.Principal != items[j].Scope.Principal {
			return items[i].Scope.Principal < items[j].Scope.Principal
		}
		return items[i].Key < items[j].Key
	})
	for i := 1; i < len(items); i++ {
		previous, current := items[i-1], items[i]
		if previous.Scope == current.Scope && previous.Key == current.Key {
			return nil, store.ErrInvalidArgument
		}
	}
	return &MemoryReader[T]{records: items, maxPage: maxPage}, nil
}

// Read returns a record only when both tenant and principal match.
func (r *MemoryReader[T]) Read(ctx context.Context, scope store.Scope, key string) (store.Record[T], error) {
	var zero store.Record[T]
	if ctx == nil {
		return zero, store.ErrInvalidArgument
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	if strings.TrimSpace(scope.Tenant) == "" || strings.TrimSpace(scope.Principal) == "" || strings.TrimSpace(key) == "" {
		return zero, store.ErrInvalidArgument
	}
	for _, item := range r.records {
		if item.Scope == scope && item.Key == key {
			return item.Record, nil
		}
	}
	return zero, store.ErrNotFound
}

// List returns a stable key-ordered page. Fixture cursors are scope-bound but
// unsigned; they test pagination wiring, not the authenticated SQL cursor.
func (r *MemoryReader[T]) List(ctx context.Context, scope store.Scope, after store.Cursor, limit int) (store.Page[T], error) {
	if ctx == nil {
		return store.Page[T]{}, store.ErrInvalidArgument
	}
	if err := ctx.Err(); err != nil {
		return store.Page[T]{}, err
	}
	if strings.TrimSpace(scope.Tenant) == "" || strings.TrimSpace(scope.Principal) == "" || limit < 1 || limit > r.maxPage {
		return store.Page[T]{}, store.ErrInvalidArgument
	}
	offset := 0
	if after != "" {
		if len(after) > 4096 {
			return store.Page[T]{}, store.ErrInvalidCursor
		}
		payload, err := base64.RawURLEncoding.Strict().DecodeString(string(after))
		var cursor memoryCursor
		if err != nil || json.Unmarshal(payload, &cursor) != nil || cursor.Tenant != scope.Tenant || cursor.Principal != scope.Principal || cursor.Offset <= 0 {
			return store.Page[T]{}, store.ErrInvalidCursor
		}
		offset = cursor.Offset
	}

	items := make([]store.Record[T], 0, limit)
	seen := 0
	more := false
	for _, item := range r.records {
		if item.Scope != scope {
			continue
		}
		if seen < offset {
			seen++
			continue
		}
		if len(items) == limit {
			more = true
			break
		}
		items = append(items, item.Record)
		seen++
	}
	if offset != 0 && len(items) == 0 {
		return store.Page[T]{}, store.ErrInvalidCursor
	}
	page := store.Page[T]{Items: items}
	if more {
		payload, err := json.Marshal(memoryCursor{Tenant: scope.Tenant, Principal: scope.Principal, Offset: offset + len(items)})
		if err != nil {
			return store.Page[T]{}, store.ErrInvalidCursor
		}
		if base64.RawURLEncoding.EncodedLen(len(payload)) > 4096 {
			return store.Page[T]{}, store.ErrInvalidArgument
		}
		page.Next = store.Cursor(base64.RawURLEncoding.EncodeToString(payload))
	}
	return page, nil
}
