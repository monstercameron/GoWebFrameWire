//go:build !js || !wasm

package store

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"io"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/monstercameron/GoWebFrameWerks/db"
)

func FuzzVerifyCursor(f *testing.F) {
	f.Add("")
	f.Add("not-a-cursor")
	f.Add("eyJ2IjoxfQ")
	f.Fuzz(func(t *testing.T, raw string) {
		if len(raw) > 8192 {
			t.Skip()
		}
		reader := testReader(t)
		_, _ = reader.verify(Cursor(raw), Scope{Tenant: "tenant", Principal: "principal"})
	})
}

func TestCursorSizeAndCanonicalEncoding(t *testing.T) {
	r := testReader(t)
	scope := Scope{Tenant: "t", Principal: "p"}
	if _, err := r.sign(scope, []byte(strconv.Quote(strings.Repeat("v", 4096)))); !errors.Is(err, ErrInvalidCursor) {
		t.Fatalf("oversize cursor got %v", err)
	}
	cursor, err := r.sign(scope, []byte("1"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.verify(cursor+"\n", scope); !errors.Is(err, ErrInvalidCursor) {
		t.Fatalf("noncanonical cursor got %v", err)
	}
}

func TestCursorIsBoundToTenantPrincipalAndQuery(t *testing.T) {
	reader := testReader(t)
	scope := Scope{Tenant: "tenant-a", Principal: "user-a:grant-2:rev-7"}
	cursor, err := reader.sign(scope, []byte(`{"created":"2026-12-20T12:00:00Z","id":"r-9"}`))
	if err != nil {
		t.Fatal(err)
	}
	position, err := reader.verify(cursor, scope)
	if err != nil {
		t.Fatalf("verify valid cursor: %v", err)
	}
	if got, want := string(position), `{"created":"2026-12-20T12:00:00Z","id":"r-9"}`; got != want {
		t.Fatalf("got position %q, want %q", got, want)
	}

	for _, tc := range []struct {
		name  string
		scope Scope
		query string
	}{
		{name: "other tenant", scope: Scope{Tenant: "tenant-b", Principal: scope.Principal}, query: "feed-v1"},
		{name: "other principal", scope: Scope{Tenant: scope.Tenant, Principal: "user-b"}, query: "feed-v1"},
		{name: "other query", scope: scope, query: "feed-v2"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			copy := *reader
			copy.cfg.QueryID = tc.query
			if _, err := copy.verify(cursor, tc.scope); !errors.Is(err, ErrInvalidCursor) {
				t.Fatalf("got error %v, want ErrInvalidCursor", err)
			}
		})
	}
}

func TestCursorRejectsForgedMalformedAndExpiredTokens(t *testing.T) {
	now := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	reader := testReader(t)
	reader.cfg.Now = func() time.Time { return now }
	scope := Scope{Tenant: "tenant-a", Principal: "user-a"}
	cursor, err := reader.sign(scope, []byte(`"last-id"`))
	if err != nil {
		t.Fatal(err)
	}
	forged := Cursor(string(cursor)[:len(cursor)-1] + "x")
	for _, tc := range []struct {
		name   string
		cursor Cursor
	}{
		{name: "forged", cursor: forged},
		{name: "malformed", cursor: "not-a-cursor"},
		{name: "oversized", cursor: Cursor(string(make([]byte, 4097)))},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := reader.verify(tc.cursor, scope); !errors.Is(err, ErrInvalidCursor) {
				t.Fatalf("got error %v, want ErrInvalidCursor", err)
			}
		})
	}
	now = now.Add(time.Minute)
	if _, err := reader.verify(cursor, scope); !errors.Is(err, ErrInvalidCursor) {
		t.Fatalf("got error %v, want expired cursor rejection", err)
	}
}

func TestListRejectsInvalidBoundsAndCanceledContext(t *testing.T) {
	reader := testReader(t)
	for _, limit := range []int{0, -1, 4} {
		if _, err := reader.List(context.Background(), Scope{Tenant: "t", Principal: "p"}, "", limit); !errors.Is(err, ErrInvalidArgument) {
			t.Fatalf("limit %d: got error %v, want ErrInvalidArgument", limit, err)
		}
	}
	if _, err := reader.List(context.Background(), Scope{Tenant: "", Principal: "p"}, "", 1); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("got error %v, want invalid scope", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := reader.List(ctx, Scope{Tenant: "t", Principal: "p"}, "", 1); !errors.Is(err, context.Canceled) {
		t.Fatalf("got error %v, want context.Canceled", err)
	}
}

func TestCheckRevision(t *testing.T) {
	if err := CheckRevision(Revision(8), Revision(8)); err != nil {
		t.Fatalf("matching revision: got %v, want nil", err)
	}
	if err := CheckRevision(Revision(8), Revision(9)); !errors.Is(err, ErrStaleRevision) {
		t.Fatalf("mismatched revision: got %v, want ErrStaleRevision", err)
	}
}

func TestListReappliesTenantAndFetchesOneExtraRow(t *testing.T) {
	state := &queryState{values: [][]driver.Value{{"r-1", int64(1)}, {"r-2", int64(1)}, {"r-3", int64(1)}}}
	database := sql.OpenDB(stubConnector{state: state})
	t.Cleanup(func() { _ = database.Close() })
	reader, err := New(database, ReaderConfig[string]{
		QueryID: "posts-v1", Order: "created_at,id", ReadSQL: "read", ListSQL: "list", ListAfterSQL: "list-after",
		MaxPage: 2, CursorTTL: time.Minute, SigningKey: []byte("0123456789abcdef0123456789abcdef"),
		Scan: func(scanner db.Scanner) (Record[string], error) {
			var value string
			var revision int64
			if err := scanner.Scan(&value, &revision); err != nil {
				return Record[string]{}, err
			}
			return Record[string]{Value: value, Revision: Revision(revision)}, nil
		},
		Position: func(value string) ([]byte, error) { return json.Marshal(value) },
		AfterArgs: func(position []byte) ([]any, error) {
			var value string
			if err := json.Unmarshal(position, &value); err != nil {
				return nil, err
			}
			return []any{value}, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	missing := reader.cfg
	missing.ListAfterSQL = "  "
	if _, err := New(database, missing); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("missing continuation SQL got %v, want invalid argument", err)
	}
	if _, err := reader.List(t.Context(), Scope{Tenant: "t", Principal: "\xff"}, "", 1); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("invalid UTF-8 principal got %v, want invalid argument", err)
	}
	scope := Scope{Tenant: "tenant-north", Principal: "user-7:grant-2"}
	page, err := reader.List(context.Background(), scope, "", 2)
	if err != nil {
		t.Fatal(err)
	}
	if len(page.Items) != 2 || page.Next == "" {
		t.Fatalf("got %d items and next %q, want 2 items and continuation", len(page.Items), page.Next)
	}
	if got := page.Items[1].Revision; got != Revision(1) {
		t.Fatalf("got revision %d, want 1", got)
	}
	state.mu.Lock()
	gotArgs := append([]driver.NamedValue(nil), state.args...)
	state.mu.Unlock()
	wantArgs := []driver.NamedValue{{Ordinal: 1, Value: "tenant-north"}, {Ordinal: 2, Value: int64(3)}}
	if !reflect.DeepEqual(gotArgs, wantArgs) {
		t.Fatalf("got SQL args %#v, want %#v", gotArgs, wantArgs)
	}
	if _, err := reader.List(context.Background(), Scope{Tenant: "tenant-south", Principal: scope.Principal}, page.Next, 2); !errors.Is(err, ErrInvalidCursor) {
		t.Fatalf("got error %v, want cross-tenant cursor rejection", err)
	}
	state.mu.Lock()
	queryCount := state.queryCount
	state.mu.Unlock()
	if queryCount != 1 {
		t.Fatalf("got %d SQL queries, want cursor rejected before query", queryCount)
	}
	state.mu.Lock()
	state.values = [][]driver.Value{{"r-4", int64(2)}}
	state.mu.Unlock()
	last, err := reader.List(context.Background(), scope, page.Next, 2)
	if err != nil {
		t.Fatal(err)
	}
	if len(last.Items) != 1 || last.Next != "" {
		t.Fatalf("got %d items and next %q, want one final item and no cursor", len(last.Items), last.Next)
	}
	state.mu.Lock()
	gotArgs = append(gotArgs[:0], state.args...)
	state.mu.Unlock()
	wantArgs = []driver.NamedValue{{Ordinal: 1, Value: "tenant-north"}, {Ordinal: 2, Value: "r-2"}, {Ordinal: 3, Value: int64(3)}}
	if !reflect.DeepEqual(gotArgs, wantArgs) {
		t.Fatalf("got continuation SQL args %#v, want %#v", gotArgs, wantArgs)
	}
}

func testReader(t *testing.T) *Reader[string] {
	t.Helper()
	return &Reader[string]{cfg: ReaderConfig[string]{
		QueryID: "feed-v1", Order: "created_at,id", MaxPage: 3, CursorTTL: time.Minute,
		SigningKey: []byte("0123456789abcdef0123456789abcdef"), Now: func() time.Time {
			return time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
		},
	}}
}

type queryState struct {
	mu         sync.Mutex
	values     [][]driver.Value
	args       []driver.NamedValue
	queryCount int
}

type stubConnector struct{ state *queryState }

func (c stubConnector) Connect(context.Context) (driver.Conn, error) {
	return stubConn{state: c.state}, nil
}
func (stubConnector) Driver() driver.Driver { return stubDriver{} }

type stubDriver struct{}

func (stubDriver) Open(string) (driver.Conn, error) { return nil, errors.New("unused") }

type stubConn struct{ state *queryState }

func (stubConn) Prepare(string) (driver.Stmt, error) { return nil, errors.New("unsupported") }
func (stubConn) Close() error                        { return nil }
func (stubConn) Begin() (driver.Tx, error)           { return nil, errors.New("unsupported") }
func (c stubConn) QueryContext(_ context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	if (query != "list" || len(args) != 2) && (query != "list-after" || len(args) != 3) {
		return nil, errors.New("statement and bind count mismatch")
	}
	c.state.mu.Lock()
	defer c.state.mu.Unlock()
	c.state.queryCount++
	c.state.args = append(c.state.args[:0], args...)
	values := append([][]driver.Value(nil), c.state.values...)
	return &stubRows{values: values}, nil
}

type stubRows struct{ values [][]driver.Value }

func (*stubRows) Columns() []string { return []string{"value", "revision"} }
func (*stubRows) Close() error      { return nil }
func (r *stubRows) Next(dest []driver.Value) error {
	if len(r.values) == 0 {
		return io.EOF
	}
	copy(dest, r.values[0])
	r.values = r.values[1:]
	return nil
}
