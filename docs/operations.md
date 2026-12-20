# Operating a Wire application

Wire is experimental. This guide covers operator actions and one executable PostgreSQL recovery drill. The [v1 rehearsal](v1.md#release-rehearsal) still requires the generated feed, two live instances, a browser and a verified ingress.

## Restore drill

Use an empty, disposable PostgreSQL 17 cluster listening on loopback. The test creates a random schema, a second database and a temporary custom-format dump. It removes only its own resources at cleanup. Use a disposable role with schema creation and database creation privileges. Never give the normal application role these extra privileges.

1. Put matching `pg_dump` and `pg_restore` clients on PATH. Set `WIRE_POSTGRES_DSN` outside the repository to a local PostgreSQL URL with explicit user, numeric loopback host, port, database name and `sslmode=disable` as the sole query parameter. The drill uses a direct local connection. Production connections require authenticated transport.
2. From a clean Wire checkout, run the following in a fresh PowerShell session.

```powershell
$env:GOWORK = 'off'
$env:GOTOOLCHAIN = 'go1.28rc1'
$env:WIRE_TEST_RESTORE = '1'
go -C providers/sql test -count=1 -timeout=90s -v -run '^TestCommitAcrossTwoPools$/^restore$' ./examples/feedcommit
```

3. Require an explicit PASS for `TestCommitAcrossTwoPools/restore`. Never accept a skip as recovery evidence. Save the Git SHA, Go and PostgreSQL versions, client versions, outcome and elapsed time. Exclude connection strings, database contents and credentials.

The [test](../providers/sql/examples/feedcommit/restore_test.go) commits two approved posts, snapshots the isolated schema with `pg_dump --format=custom`, revokes one grant after the snapshot and restores into a fresh database with `pg_restore --single-transaction --exit-on-error --no-owner --no-privileges`. It reapplies that revocation before serving either identity. It verifies denial for the revoked grant, a single replayable receipt for the valid caller, and two posts with their event heads, events, consumed approvals, completed replay rows and untouched jobs.

A candidate migration then adds a column and fails a required constraint on existing rows. The drill checks SQLSTATE 23502, rolls back the transaction, verifies the column is absent and reopens the original reader on a fresh pool. The same receipt must still replay without another write. This tests transactional DDL rollback on PostgreSQL. Live binary rollback, data loss objectives and point-in-time recovery need separate rehearsals.

## Production backup and recovery

- Set a maximum acceptable data loss interval and recovery duration with the application owner. Schedule encrypted backups and, where needed, continuous WAL archiving. Keep a protected off-host copy. Record the schema ledger, application version, object versions, key references and recovery point together. Test restoration to a separate environment before relying on a backup.
- Withdraw readiness and fence writes, job consumers and outbound effects. Preserve the source for investigation. Select a known-good recovery point and restore to an isolated database. Restore roles and grants from reviewed configuration. Verify migration checksums and data ownership before admitting traffic.
- Compare recent business keys, receipts, outbox heads, retention watermarks, approvals, uploads and job attempts with independent records. A late external success may be missing from the backup. Reconcile it with the provider by stable key before permitting another attempt. Keep ambiguous work stopped.
- A backup can resurrect revoked access. Reapply session and grant revocations from an authoritative source. If that history is incomplete, invalidate affected sessions, grants and outstanding approvals and require fresh sign-in and approval. Do not use stale caches as proof of permission.
- Start with empty caches. Rebuild snapshots and cursors against the restored event log. A cursor beyond the restored head requires a fresh authorized snapshot. Verify both allowed reads and denied requests on each instance. Resume consumers and writes only after fencing the old primary. Compare the actual recovery point and elapsed time with the agreed limits.

## Rollback and incidents

1. On elevated errors, duplicate writes or unexpected access, stop the rollout. Record UTC time, release identifiers, affected tenants and redacted trace IDs. For suspected exposure, isolate affected paths immediately and follow the [private reporting policy](../SECURITY.md).
2. Keep the previous binary and both sets of immutable browser assets available. Withdraw one replica, drain requests and upgraded connections, and restore the previous binary only if the live schema and stored encodings remain compatible. Leave additive migrations in place. For an incompatible change, keep writers fenced while choosing a reviewed forward repair or isolated recovery.
3. Check readiness, protected status, an authorized query, a denied request, an existing browser cursor, an identical retry and job counts before returning traffic. Repeat on the next replica. Record unresolved effects and incident ownership. Never replay a mutation solely because a browser reconnected.
4. For suspected credential compromise revoke the affected key first, terminate affected streams and invalidate sessions. For planned rotation distribute the new verification key before switching issuers. Retire the old key after the accepted lifetime and clock-skew window. Rotate service and database credentials through the secret store, recycle pools and prove retired credentials fail on both instances.

## Logs and evidence

Emit structured diagnostics to stdout. The collector owns deletion, rotation, access controls and legal holds. The [proposed defaults](trust-boundaries.md) keep diagnostics and traces for at most seven days and security audit records for at least thirty days. Verify the deployed policy and test redaction before archiving evidence. Exclude raw URLs, payloads, cookies, tokens, approval references, provider responses, database archives and environment dumps from CI artifacts.

Release sign-off still requires the [compatibility evidence](compatibility.md), license review, clean consumer install, Pages checks, security review, sustained load and live rolling deployment evidence tracked by [#66](https://github.com/monstercameron/GoWebFrameWire/issues/66).
