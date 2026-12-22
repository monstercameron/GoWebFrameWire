# Database migration and restore

## Migration

Run a reviewed plan first: `fw migrate plan --wire .\wire.json`. Inspect the SQL and checksum, confirm a backup and rollback/forward-repair owner, then apply: `fw migrate apply --wire .\wire.json`. Check the migration ledger, database readiness and application error rate before enabling writes. Keep migrations additive during a rolling update.

## PostgreSQL restore drill

Use the exact disposable-cluster procedure in [operations.md](../operations.md#restore-drill): PostgreSQL 17, `pg_dump`/`pg_restore` 17, loopback DSN and synthetic data only. Commands:

```powershell
$env:GOWORK = 'off'
$env:GOTOOLCHAIN = 'go1.28rc1'
$env:WIRE_TEST_RESTORE = '1'
go -C providers/sql test -count=1 -timeout=90s -v -run '^TestCommitAcrossTwoPools$/^restore$' ./examples/feedcommit
```

Require explicit PASS, never SKIP. Observe dump/restore exit status, migration checksum, revocation enforcement, replay receipt, event head and elapsed recovery time. Restore to a separate database; fence the old primary before reopening writes. Live PITR and production objectives are untested.

Evidence: [`TestApplyLifecycleAndReopen`](../../providers/sql/migrate/apply_test.go), [`restore_test.go`](../../providers/sql/examples/feedcommit/restore_test.go), and the PostgreSQL/MySQL [CI job](../../.github/workflows/root.yml).
