package feed_test

import (
	"context"
	"crypto/rand"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	sqlstore "github.com/monstercameron/GoWebFrameWire/providers/sql"
	"github.com/monstercameron/GoWebFrameWire/providers/sql/feed"
	"github.com/monstercameron/GoWebFrameWire/providers/sql/mysql"
	"github.com/monstercameron/GoWebFrameWire/providers/sql/postgres"
	"github.com/monstercameron/GoWebFrameWire/providers/sql/sqlite"
	"github.com/monstercameron/GoWebFrameWire/store"
)

func TestRepository(t *testing.T) {
	for _, engine := range []sqlstore.Engine{sqlstore.SQLite, sqlstore.PostgreSQL, sqlstore.MySQL} {
		t.Run(string(engine), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			var pool *sql.DB
			var classify func(error) error
			var err error
			switch engine {
			case sqlstore.SQLite:
				pool, err = sqlite.Open(ctx, filepath.Join(t.TempDir(), "feed.db"), 3*time.Second)
				classify = sqlite.Classify
			case sqlstore.PostgreSQL:
				pool, err = postgres.Open(ctx, dsn(t, "WIRE_POSTGRES_DSN"))
				classify = postgres.Classify
			case sqlstore.MySQL:
				pool, err = mysql.Open(ctx, dsn(t, "WIRE_MYSQL_DSN"))
				classify = mysql.Classify
			}
			if err != nil {
				t.Fatal(err)
			}
			defer pool.Close()
			schema, err := feed.Schema(engine)
			if err != nil {
				t.Fatal(err)
			}
			// Fail if the table exists. Never drop a table we didn't create.
			if _, err := pool.ExecContext(ctx, schema); err != nil {
				t.Fatal(err)
			}
			defer func() {
				cleanup, stop := context.WithTimeout(context.Background(), 5*time.Second)
				defer stop()
				if _, err := pool.ExecContext(cleanup, "DROP TABLE wire_feed"); err != nil {
					t.Error(err)
				}
			}()
			key := make([]byte, 32)
			if _, err := rand.Read(key); err != nil {
				t.Fatal(err)
			}
			repo, err := feed.New(pool, engine, classify, key)
			if err != nil {
				t.Fatal(err)
			}
			checkFeed(t, ctx, repo)
			if err := pool.PingContext(ctx); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestSQLiteRepositorySurvivesPoolRestart(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "feed.db")
	key := make([]byte, 32)
	if _, err := rand.Read(key); err != nil {
		t.Fatal(err)
	}

	pool, err := sqlite.Open(ctx, path, 3*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if pool != nil {
			if err := pool.Close(); err != nil {
				t.Errorf("close SQLite pool: %v", err)
			}
		}
	})
	schema, err := feed.Schema(sqlstore.SQLite)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pool.ExecContext(ctx, schema); err != nil {
		t.Fatal(err)
	}
	repo, err := feed.New(pool, sqlstore.SQLite, sqlite.Classify, key)
	if err != nil {
		t.Fatal(err)
	}
	scope := store.Scope{Tenant: "north", Principal: "ada:rev1"}
	if err := repo.Create(ctx, scope, feed.Post{ID: "persisted", Rank: 7, Body: "survives restart"}); err != nil {
		t.Fatal(err)
	}
	if err := pool.Close(); err != nil {
		t.Fatal(err)
	}
	pool = nil

	pool, err = sqlite.Open(ctx, path, 3*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	repo, err = feed.New(pool, sqlstore.SQLite, sqlite.Classify, key)
	if err != nil {
		t.Fatal(err)
	}
	got, err := repo.Read(ctx, scope, "persisted")
	if err != nil {
		t.Fatal(err)
	}
	want := feed.Post{ID: "persisted", Rank: 7, Body: "survives restart"}
	if got.Value != want || got.Revision != 1 {
		t.Fatalf("got record %+v, want %+v at revision 1", got, want)
	}
}

func dsn(t *testing.T, key string) string {
	t.Helper()
	value := os.Getenv(key)
	if value == "" {
		t.Skipf("%s is unset", key)
	}
	return value
}

func checkFeed(t *testing.T, ctx context.Context, r *feed.Repository) {
	t.Helper()
	scope := store.Scope{Tenant: "North", Principal: "ada:rev1"}
	other := store.Scope{Tenant: "north", Principal: scope.Principal}
	for _, p := range []feed.Post{{ID: "z", Rank: 2, Body: "last"}, {ID: "b", Rank: 1, Body: "second"}, {ID: "a", Rank: 1, Body: "first"}} {
		if err := r.Create(ctx, scope, p); err != nil {
			t.Fatal(err)
		}
	}
	if err := r.Create(ctx, other, feed.Post{ID: "a", Body: "private"}); err != nil {
		t.Fatal(err)
	}
	if err := r.Create(ctx, scope, feed.Post{ID: "a"}); !errors.Is(err, sqlstore.ErrDuplicate) {
		t.Fatalf("got %v, want duplicate", err)
	}
	first, err := r.List(ctx, scope, "", 1)
	if err != nil || len(first.Items) != 1 || first.Items[0].Value.ID != "a" || first.Next == "" {
		t.Fatalf("first page got %+v, %v", first, err)
	}
	last, err := r.List(ctx, scope, first.Next, 2)
	if err != nil || len(last.Items) != 2 || last.Items[0].Value.ID != "b" || last.Items[1].Value.ID != "z" || last.Next != "" {
		t.Fatalf("last page got %+v, %v", last, err)
	}
	if _, err := r.List(ctx, other, first.Next, 1); !errors.Is(err, store.ErrInvalidCursor) {
		t.Fatalf("cross-tenant cursor got %v", err)
	}
	if _, err := r.List(ctx, scope, first.Next+"x", 1); !errors.Is(err, store.ErrInvalidCursor) {
		t.Fatalf("forged cursor got %v", err)
	}
	if rev, err := r.Edit(ctx, scope, "a", "first", 1); err != nil || rev != 1 {
		t.Fatalf("unchanged got %d,%v", rev, err)
	}
	if _, err := r.Edit(ctx, other, "b", "wrong tenant", 1); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("absent row got %v", err)
	}
	start := make(chan struct{})
	result := make(chan error, 2)
	for _, body := range []string{"one", "two"} {
		go func() {
			<-start
			_, err := r.Edit(ctx, scope, "a", body, 1)
			result <- err
		}()
	}
	close(start)
	a, b := <-result, <-result
	if a != nil {
		a, b = b, a
	}
	if a != nil || !errors.Is(b, store.ErrStaleRevision) {
		t.Fatalf("writers got %v and %v, want success and stale revision", a, b)
	}
	got, err := r.Read(ctx, scope, "a")
	if err != nil || got.Revision != 2 || (got.Value.Body != "one" && got.Value.Body != "two") {
		t.Fatalf("committed row got %+v,%v", got, err)
	}
	if _, err := r.Edit(ctx, scope, "a", got.Value.Body, 1); !errors.Is(err, store.ErrStaleRevision) {
		t.Fatalf("stale unchanged row got %v", err)
	}
	private, err := r.Read(ctx, other, "a")
	if err != nil || private.Value.Body != "private" || private.Revision != 1 {
		t.Fatalf("other tenant got %+v,%v", private, err)
	}
	stopped, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := r.Edit(stopped, scope, "a", "cancelled", 2); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled edit got %v", err)
	}
}
