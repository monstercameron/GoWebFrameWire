package feedcommit

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"net/netip"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/monstercameron/GoWebFrameWire/providers/sql/pggrant"
)

// testRestore runs only against an explicitly enabled disposable cluster.
// The source schema belongs to pgtest. Never restore over the source.
func testRestore(t *testing.T, ctx context.Context, dsn string, source *Service) {
	t.Helper()
	if os.Getenv("WIRE_TEST_RESTORE") != "1" {
		t.Skip("set WIRE_TEST_RESTORE=1 on a disposable loopback PostgreSQL cluster")
	}
	u, err := url.Parse(dsn)
	if err != nil || (u.Scheme != "postgres" && u.Scheme != "postgresql") || u.User == nil || u.Port() == "" {
		t.Fatal("restore drill requires a PostgreSQL URL with an explicit user and port")
	}
	ip, err := netip.ParseAddr(u.Hostname())
	if err != nil || !ip.IsLoopback() || u.Query().Get("sslmode") != "disable" {
		t.Fatal("restore drill requires a disposable loopback server with sslmode=disable")
	}
	var host string
	if err := source.pool.QueryRowContext(ctx, "SELECT host(inet_server_addr())").Scan(&host); err != nil || host != ip.String() {
		t.Fatal("source pool does not match the loopback database")
	}
	schema := u.Query().Get("search_path")
	if !regexp.MustCompile(`^wire_test_[a-f0-9]{24}$`).MatchString(schema) {
		t.Fatal("restore drill requires the isolated pgtest schema")
	}
	// Ensure pg_dump and database/sql refer to the same server and schema.
	for k := range u.Query() {
		if k != "search_path" && k != "sslmode" {
			t.Fatal("unexpected restore drill connection option")
		}
	}
	db := strings.TrimPrefix(u.Path, "/")
	if !regexp.MustCompile(`^[a-zA-Z0-9_]+$`).MatchString(db) {
		t.Fatal("invalid source database name")
	}
	archive := filepath.Join(t.TempDir(), "feed.dump")
	target := "wire_restore_" + uniqueID(t)
	p, a, post := prepare(t, ctx, source.grants, source.approvals)
	if _, err := source.Commit(ctx, p, a, post); err != nil {
		t.Fatal(err)
	}
	revoked, approval, other := prepare(t, ctx, source.grants, source.approvals)
	if _, err := source.Commit(ctx, revoked, approval, other); err != nil {
		t.Fatal(err)
	}
	runPG(t, ctx, u, "pg_dump", "--format=custom", "--schema="+schema, "--file="+archive, "--dbname="+db)
	// An archive cannot know about a revocation made after its snapshot.
	if _, err := source.grants.Revoke(ctx, revoked, revoked.Revision); err != nil {
		t.Fatal(err)
	}
	if _, err := source.pool.ExecContext(ctx, "CREATE DATABASE "+target+" TEMPLATE template0"); err != nil {
		t.Fatalf("create disposable recovery database: %v", err)
	}
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		// Only the random database successfully created by this test is removed.
		if _, err := source.pool.ExecContext(cleanup, "DROP DATABASE "+target); err != nil {
			t.Errorf("drop recovery database: %v", err)
		}
	})
	runPG(t, ctx, u, "pg_restore", "--no-owner", "--no-privileges", "--single-transaction", "--exit-on-error", "--dbname="+target, archive)
	u.Path = "/" + target
	u.RawPath = ""
	restored := openPool(t, ctx, u.String())
	service, err := New(restored)
	if err != nil {
		t.Fatal(err)
	}
	// Reapply the known revocation before accepting requests or starting workers.
	if _, err := service.grants.Revoke(ctx, revoked, revoked.Revision); err != nil {
		t.Fatal(err)
	}
	if _, err := service.Resume(ctx, revoked, approval.ID, approval.Key.OperationID, other); !errors.Is(err, pggrant.ErrConflict) {
		t.Fatalf("revoked retry got %v, want grant conflict", err)
	}
	assertOnce(t, ctx, restored, approval.Key.OperationID)
	verifyReceipt := func(s *Service) {
		t.Helper()
		result, err := s.Resume(ctx, p, a.ID, a.Key.OperationID, post)
		if err != nil || !result.Replayed || !bytes.Equal(result.PublicBytes, []byte(publicReceipt)) {
			t.Fatalf("expected original public receipt, replayed=%t err=%v", result.Replayed, err)
		}
		assertOnce(t, ctx, s.pool, a.Key.OperationID)
	}
	verifyReceipt(service)
	var heads, receipts, approvals, jobs int
	if err := restored.QueryRowContext(ctx, `SELECT
		(SELECT count(*) FROM wire_event_heads WHERE sequence=1),
		(SELECT count(*) FROM wire_replay WHERE complete),
		(SELECT count(*) FROM wire_approvals WHERE state='consumed'),
		(SELECT count(*) FROM wire_jobs WHERE attempts=0 AND completed_at IS NULL AND NOT terminal)`).
		Scan(&heads, &receipts, &approvals, &jobs); err != nil {
		t.Fatal(err)
	}
	if heads != 2 || receipts != 2 || approvals != 2 || jobs != 2 {
		t.Fatalf("restored heads/receipts/approvals/jobs got %d/%d/%d/%d, want two each", heads, receipts, approvals, jobs)
	}
	// Exercise a failed transactional expansion and reopen the previous reader.
	rollbackExpansion(t, ctx, restored)
	previous, err := New(openPool(t, ctx, u.String()))
	if err != nil {
		t.Fatal(err)
	}
	verifyReceipt(previous)
	verifyReceipt(source)
}

func rollbackExpansion(t *testing.T, ctx context.Context, db *sql.DB) {
	t.Helper()
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback() }() // Release the transaction on assertion failure.
	if _, err := tx.ExecContext(ctx, "ALTER TABLE feed_posts ADD COLUMN candidate_version integer"); err != nil {
		t.Fatal(err)
	}
	_, err = tx.ExecContext(ctx, "ALTER TABLE feed_posts ALTER COLUMN candidate_version SET NOT NULL")
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != "23502" {
		t.Fatalf("required column without backfill got %v, want not-null violation", err)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	var present bool
	if err := db.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM information_schema.columns
		WHERE table_schema=current_schema() AND table_name='feed_posts' AND column_name='candidate_version')`).Scan(&present); err != nil || present {
		t.Fatalf("candidate column present=%t, err=%v, want clean rollback", present, err)
	}
}

// runPG never passes credentials on the command line or logs tool output.
func runPG(t *testing.T, ctx context.Context, u *url.URL, tool string, args ...string) {
	t.Helper()
	cmd := exec.CommandContext(ctx, tool, append([]string{"--no-password"}, args...)...)
	for _, entry := range os.Environ() {
		key, _, _ := strings.Cut(entry, "=")
		key = strings.ToUpper(key)
		if !strings.HasPrefix(key, "PG") && !strings.HasPrefix(key, "WIRE_") {
			cmd.Env = append(cmd.Env, entry)
		}
	}
	password, _ := u.User.Password()
	cmd.Env = append(cmd.Env, "PGHOST="+u.Hostname(), "PGPORT="+u.Port(), "PGUSER="+u.User.Username(), "PGPASSWORD="+password, "PGSSLMODE=disable")
	if err := cmd.Run(); err != nil {
		t.Fatalf("%s failed: %v", tool, err)
	}
}
