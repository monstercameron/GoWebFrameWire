//go:build unix

package pgjob

import (
	"bufio"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/monstercameron/GoWebFrameWire/providers/sql/internal/pgtest"
	"github.com/monstercameron/GoWebFrameWire/providers/sql/postgres"
)

const leaseWorkerEnv = "WIRE_TEST_LEASE_WORKER"

// jobLease returns the lease under test. The budget is 30s, renewed every 10s;
// WIRE_JOB_LEASE=30s runs it at full length.
func jobLease(t *testing.T) time.Duration {
	t.Helper()
	raw := os.Getenv("WIRE_JOB_LEASE")
	if raw == "" {
		return 3 * time.Second
	}
	lease, err := time.ParseDuration(raw)
	if err != nil || lease < time.Second || lease > time.Minute {
		t.Fatalf("WIRE_JOB_LEASE = %q, want a duration from 1s to 1m", raw)
	}
	return lease
}

// applyEffect is a business write that is unique per job, not per attempt.
func applyEffect(ctx context.Context, db *sql.DB, j Job) (bool, error) {
	res, err := db.ExecContext(ctx, `INSERT INTO effects (scope, job_key, generation)
		VALUES ($1, $2, $3) ON CONFLICT (scope, job_key) DO NOTHING`, j.Scope, j.Key, j.Generation)
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	return n == 1, err
}

// TestLeaseWorkerProcess is the worker that TestWorkerLossAtJobLease kills or
// suspends. It does nothing when run on its own.
func TestLeaseWorkerProcess(t *testing.T) {
	mode := os.Getenv(leaseWorkerEnv)
	if mode == "" {
		t.Skip("helper process for TestWorkerLossAtJobLease")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 6*time.Minute)
	defer cancel()
	lease := jobLease(t)
	db, err := postgres.Open(ctx, os.Getenv("WIRE_POSTGRES_DSN"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	q, err := New(db, 5, time.Second, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	job, err := q.Claim(ctx, "first", lease)
	if err != nil {
		t.Fatal(err)
	}
	fmt.Println("worker: claimed")
	// Renew past the first lease, so that only renewal explains ownership.
	for i := 1; ; i++ {
		time.Sleep(lease / 3)
		if _, err := q.Renew(ctx, job.Scope, job.Key, job.Generation, lease); err != nil {
			fmt.Println("worker: renew lost:", errors.Is(err, ErrLeaseLost))
			break
		}
		if i == 4 {
			if mode == "after effect" {
				if first, err := applyEffect(ctx, db, job); err != nil || !first {
					t.Fatalf("effect = %t, %v", first, err)
				}
			}
			fmt.Println("worker: ready")
		}
	}
	fmt.Println("worker: ack lost:", errors.Is(q.Ack(ctx, job.Scope, job.Key, job.Generation), ErrLeaseLost))
	fmt.Println("worker: fail lost:", errors.Is(q.Fail(ctx, job.Scope, job.Key, job.Generation, errors.New("late")), ErrLeaseLost))
}

// TestWorkerLossAtJobLease loses a worker process that renews on schedule:
// killed before its effect, killed between effect and acknowledgement, and
// suspended until another worker owns the job. The next worker must wait for
// the last lease to expire, and the suspended one must not touch the job.
func TestWorkerLossAtJobLease(t *testing.T) {
	lease := jobLease(t)
	for _, mode := range []string{"before effect", "after effect", "suspended"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			dsn := pgtest.DSN(t)
			ctx, cancel := context.WithTimeout(t.Context(), 4*lease+30*time.Second)
			defer cancel()
			db, err := postgres.Open(ctx, dsn)
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			for _, ddl := range []string{Schema, DueIndex, `CREATE TABLE effects (scope text, job_key text, generation bigint, PRIMARY KEY (scope, job_key))`} {
				if _, err := db.ExecContext(ctx, ddl); err != nil {
					t.Fatal(err)
				}
			}
			q, err := New(db, 5, time.Second, time.Second)
			if err != nil {
				t.Fatal(err)
			}
			if err := enqueue(ctx, q, db, "lease", "job", nil, time.Now().Add(-time.Hour)); err != nil {
				t.Fatal(err)
			}

			cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestLeaseWorkerProcess$", "-test.v")
			cmd.Env = append(os.Environ(), leaseWorkerEnv+"="+mode, "WIRE_POSTGRES_DSN="+dsn)
			out, err := cmd.StdoutPipe()
			if err != nil {
				t.Fatal(err)
			}
			if err := cmd.Start(); err != nil {
				t.Fatal(err)
			}
			waited := false
			defer func() {
				if !waited {
					_ = cmd.Process.Kill()
					_ = cmd.Wait()
				}
			}()
			lines := make(chan string, 64)
			go func() {
				defer close(lines)
				for s := bufio.NewScanner(out); s.Scan(); {
					lines <- s.Text()
				}
			}()
			// While the first worker renews, every competing claim must miss.
			await := func(want string, compete bool) {
				t.Helper()
				tick := time.NewTicker(50 * time.Millisecond)
				defer tick.Stop()
				for {
					select {
					case line, ok := <-lines:
						if !ok {
							t.Fatalf("worker exited before %q", want)
						}
						if line == want {
							return
						}
						if strings.HasPrefix(line, "worker: ") && !compete {
							t.Fatalf("worker said %q, want %q", line, want)
						}
					case <-tick.C:
						if compete {
							if j, err := q.Claim(ctx, "second", lease); !errors.Is(err, sql.ErrNoRows) {
								t.Fatalf("claim during a renewed lease = %+v, %v", j, err)
							}
						}
					case <-ctx.Done():
						t.Fatal(ctx.Err())
					}
				}
			}
			await("worker: claimed", false)
			await("worker: ready", true)

			if mode == "suspended" {
				if err := cmd.Process.Signal(syscall.SIGSTOP); err != nil {
					t.Fatal(err)
				}
			} else {
				if err := cmd.Process.Kill(); err != nil {
					t.Fatal(err)
				}
				_ = cmd.Wait()
				waited = true
			}
			time.Sleep(200 * time.Millisecond) // let a renewal already sent commit
			var expires time.Time
			if err := db.QueryRowContext(ctx, `SELECT lease_until FROM wire_jobs`).Scan(&expires); err != nil {
				t.Fatal(err)
			}
			var second Job
			for {
				second, err = q.Claim(ctx, "second", lease)
				if err == nil {
					break
				}
				if !errors.Is(err, sql.ErrNoRows) {
					t.Fatal(err)
				}
				time.Sleep(50 * time.Millisecond)
			}
			// Both times come from the database clock.
			late := second.LeaseUntil.Add(-lease).Sub(expires)
			t.Logf("lease %s: reclaimed %s after expiry", lease, late)
			if late < 0 || late > 2*time.Second {
				t.Errorf("reclaimed %s after expiry, want 0 to 2s", late)
			}
			if second.Generation != 2 || second.Attempt != 2 {
				t.Errorf("second claim = %+v, want generation and attempt 2", second)
			}

			if mode == "suspended" {
				if err := cmd.Process.Signal(syscall.SIGCONT); err != nil {
					t.Fatal(err)
				}
				for _, op := range []string{"renew", "ack", "fail"} {
					await("worker: "+op+" lost: true", false)
				}
				var rest []string
				for line := range lines {
					rest = append(rest, line)
				}
				waited = true
				if err := cmd.Wait(); err != nil {
					t.Fatalf("resumed worker: %v\n%s", err, strings.Join(rest, "\n"))
				}
			}
			if _, err := q.Renew(ctx, second.Scope, second.Key, second.Generation, lease); err != nil {
				t.Errorf("current worker cannot renew: %v", err)
			}
			first, err := applyEffect(ctx, db, second)
			if err != nil {
				t.Fatal(err)
			}
			if want := mode != "after effect"; first != want {
				t.Errorf("second worker's effect was new = %t, want %t", first, want)
			}
			if err := q.Ack(ctx, second.Scope, second.Key, second.Generation); err != nil {
				t.Fatal(err)
			}
			var effects []int64
			rows, err := db.QueryContext(ctx, `SELECT generation FROM effects`)
			if err != nil {
				t.Fatal(err)
			}
			defer rows.Close()
			for rows.Next() {
				var g int64
				if err := rows.Scan(&g); err != nil {
					t.Fatal(err)
				}
				effects = append(effects, g)
			}
			if err := rows.Err(); err != nil {
				t.Fatal(err)
			}
			want := []int64{2}
			if mode == "after effect" {
				want = []int64{1}
			}
			if !slices.Equal(effects, want) {
				t.Errorf("effects by generation = %v, want %v", effects, want)
			}
			if j, err := q.Claim(ctx, "third", lease); !errors.Is(err, sql.ErrNoRows) {
				t.Errorf("claim after completion = %+v, %v", j, err)
			}
		})
	}
}
