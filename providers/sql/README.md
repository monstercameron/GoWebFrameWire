# SQL providers

This optional module targets Go 1.28rc1 and pins Wire at commit `f058f8c` for static configuration inspection and protected status. The application owns each `*sql.DB`, its connection limits, TLS policy, schema and shutdown. Set explicit connection timeouts. Avoid writing DSNs and raw driver errors to logs or responses.

| Package | Driver | License | Behavior |
| --- | --- | --- | --- |
| `postgres` | pgx v5.13.0 stdlib | MIT | Numbered parameters, `RETURNING` and SQLSTATE classification |
| `mysql` | go-sql-driver/mysql v1.11.0 | MPL-2.0 | InnoDB, positional parameters, byte-exact tenant keys, explicit no-op detection |
| `sqlite` | modernc.org/sqlite v1.64.0 | BSD-3-Clause with bundled third-party notices | Local file, foreign keys on each connection, explicit busy timeout, one writer |

These maintained drivers handle protocol negotiation or the SQLite engine. The SQL module graph includes transitive tooling and test dependencies. Run `go list -m all` here to inspect it. Import only your chosen adapter. The root Wire module has no driver dependency. A file-backed SQLite database provides local single-host persistence.

## PostgreSQL upload metadata

Apply `pgobject.Schema`, `pgobject.IntentSchema`, `pgobject.ObjectSchema` and `pgobject.ExpiryIndex` in that order. Pass [`pgobject.New(db)`](pgobject/repository.go) and a compatible object signer to [`object.New`](../../docs/api.md#file-storage). Object bytes remain in the storage provider. The repository keeps staging keys reserved even after cleanup. Budget for one registry row per successful intent creation and never recycle a key while an old capability or worker can use it.

PostgreSQL checks expiry with its own clock. Persisted deadlines truncate to microseconds. Keep server clocks synchronized. Each cleanup pass can claim 1–1000 expired rows. Choose a lease that covers the batch and make staging deletion idempotent. A stopped worker loses its lease, and another worker can reclaim the batch without waiting for a manual reset. See the [two-pool tests](pgobject/repository_test.go).

## Reference application

The [feed repository](feed/repository.go) expects the handler to verify access to the entire tenant feed. Set `store.Scope.Principal` from the current authorization scope and revision. It binds cursors to that scope. The SQL filters by tenant. Applications with finer access rules must include those filters in the query and enforce them on writes.

Open one pool at startup with `postgres.Open(ctx, dsn)`, `mysql.Open(ctx, dsn)` or `sqlite.Open(ctx, path, busyTimeout)`. Pass the pool, corresponding engine, driver's `Classify` and an application-managed cursor signing key of at least 32 bytes to `feed.New`. Use the same signing key on all replicas. The reference queries use default driver isolation. Edits compare the expected revision inside a Werks transaction, increment on an actual change and retain the old revision on identical input. Test error categories with `errors.Is`. Reauthorize before reading or writing. Never replay a write after an unknown commit outcome.

The test-only `authlifecycle` package exercises Werks session cookies and app-owned PostgreSQL session, challenge and refresh tables across two independent adapters. The databases CI job runs it against the disposable PostgreSQL service using `WIRE_POSTGRES_DSN`; locally run `go -C providers/sql test -count=1 -v ./authlifecycle` with the same variable set. It verifies shared challenge consumption and expiry, refresh replay and family revocation, key overlap, session expiry/revocation, exact audience, ambiguous credentials and a refused database connection. These fixtures demonstrate the acceptance behavior; they are not a production token provider or migration API.

MySQL uses `?` parameters and the session's transaction isolation. Error 1062 maps to `sqlstore.ErrDuplicate`. Errors 1205 and 1213 map to `sqlstore.ErrBusy`. An edit excludes unchanged bodies from the update, then checks the locked row when no row changed. This preserves absent, stale and unchanged results with either setting of `clientFoundRows`.

Classified errors retain driver diagnostics for `errors.As`. When mounting the Werks RPC handler, use `rpc.WithErrorLogger` to record only the request ID and a safe category. The default internal error logger prints the cause, which can contain tenant keys. The [shared repository test](feed/repository_test.go) exercises this boundary with an actual duplicate insert on each provider.

SQLite requires a writable file and an existing parent directory. A busy timeout bounds lock waits per connection. A busy write can return `sqlstore.ErrBusy` and must be rolled back. Reopening the file preserves committed records and revisions. Keep quotas that span hosts in shared storage.

The optional [fw adapter](../../docs/fw-adapter.md) links all three drivers in a separate executable. Only explicit migration apply opens a database.

## Explicit migrations

Run migrations separately from serving. Use a dedicated pool, trusted single-statement steps, a bounded context and the complete version history starting at 1. Exclude transaction control from the steps. Use `feed.Schema(engine)` for the initial feed DDL. `migrate.Plan` checks an ordered ledger against exact statement checksums. `migrate.Apply` verifies the live ledger under a lock on a pinned connection.

The internal [fw migration adapter](internal/fwmigrate/migrate.go) accepts a reviewed document up to 1 MiB. Choose `postgres`, `mysql` or `sqlite` and provide the complete ordered set of steps for that engine. Each step contains one trusted SQL statement. The database address comes separately from the operator.

```json
{"engine":"sqlite","steps":[{"version":1,"name":"init","sql":"CREATE TABLE records (id INTEGER PRIMARY KEY)"}]}
```

Offline planning checks the whole history against an empty ledger and returns version, name and checksum only. It cannot tell which changes a running database still needs. Explicit apply validates before opening a dedicated pool and uses `migrate.Apply` to check the actual ledger. Replaying the same history is safe. Treat names as public metadata. Never put credentials in names or SQL.

PostgreSQL uses a transaction advisory lock. SQLite reserves the writer with `BEGIN IMMEDIATE`. Both roll back the pending batch on statement failure. MySQL uses a server-wide named lock and autocommit. Each statement gets a dirty ledger entry before execution. A crash or failed statement stops subsequent runs. With all runners stopped, inspect the actual schema and the reviewed statement. After backing up, either finish the exact change and mark that matching row clean or verify the previous schema was fully restored before removing only the uncommitted ledger entry. Never clear a dirty flag automatically. Check the stored version, name and checksum before resuming.

## PostgreSQL state shared across replicas

Install `pgsession.Schema`, `pgquota.Schema`, `pgquota.ExpiryIndex` and `pgreplay.Schema` as separate reviewed migration steps. Assign stable versions in your application's migration history.

- Pass the store returned by `pgsession.New[User]` with your pool and deployment ID to the Wire session adapter. Supply only the browser-safe user projection and issue unpredictable session IDs. Rotate to a new ID whenever user data or expiry changes. A live ID cannot be rebound. Revocations persist until expiry. Schedule `Store.Prune` in bounded batches to remove expired rows. Session rotation still revokes before issuing the new cookie and can require signing in again on failure.
- Configure `pgquota.New(pool, namespace, allowance, window)` through `wire.WithQuota`. The PostgreSQL 14+ database clock sets fixed windows. All replicas must agree on namespace and limits. Caller quotas and process-local capacity have separate lifetimes. An unavailable quota provider fails closed.
- Give `pgreplay.New(tx)` the application's READ COMMITTED transaction. Scope a Werks replay key to the caller and procedure, and digest a versioned canonical input. For a new claim, apply the business effect, complete the claim with public response bytes and call its Commit before committing the SQL transaction. Roll back the entire transaction on failure. Recheck resource access and `ReplayResult.Authorizes` on every repeat. The adapter stores at most 1 MiB of public bytes per result. Set a positive retention window of at most 30 days. Zero result expiry takes the 30-day cap. Schedule deletion of expired records separately. Never send driver errors to callers.

## Delegated writes

Install `pggrant.Schema` and `pgapproval.Schema` separately. A grant has one live revision for each tenant, subject, issuer, audience and client. Provision and revoke by expected revision. Use `Store.Revision` for fresh delivery checks. Fail closed on a database error. Keep different application audiences separate.

1. Verify the user, client, grant, resource and operation. Give `Prepare` a random opaque approval ID and at most 64 KiB of versioned canonical input, including the target and expected revision. Derive `Digest` with `rpc.ReplayDigest` from those same bytes. The scoped operation key is unique. Use a new operation ID to request a changed action.
2. Authorize the signed-in user before displaying `Pending`. Treat the approval ID as a locator. Confirm or cancel only through a CSRF-protected app action. The store does not authenticate the reviewer. Keep approval input private and expire it promptly. Retain operation bindings through the retry window.
3. On resume, reauthenticate and call [`Store.Resume`](pgapproval/resume.go) with the opaque reference, a replay key derived from the authenticated caller and stable operation ID, grant, revision and canonical input. It returns an exact, unexpired approved or consumed binding. A consumed approval can recover a recorded result only. Claim replay in a READ COMMITTED transaction, then call `pggrant.Lock` on that transaction before consuming or replaying. It holds a shared lock against concurrent revocation. Recheck resource ownership and permissions. For a new claim, call `Consume` and commit the effect and replay result together. On a repeat, verify the stored grant and approval digests before returning any result.

Mount [`pgapproval.NewPage`](pgapproval/page.go) on `GET /approve/{id}` and `POST /approve/{id}` outside any client shell fallback. Configure an exact HTTPS origin and preserve its public Host. The application ID scopes the pending operation. The audience identifies the user's own app session. The handler rejects bearer credentials and delegated reviewers. Supply session-bound CSRF issue and validation callbacks with tokens independent of session identifiers. Use `identity.Unauthenticated().Err()` or a typed denial for refusals. Unexpected provider errors return 503.

`CheckGrant` must check the requesting client, delegation, operation, grant and current revision. `ProjectReview` must show the exact target and reviewed effect without secrets. Only the escaped projection, requesting client and operation appear as review content. A successful POST records approval or cancellation and displays a receipt. The business write is separate. Keep the transactional grant check on resume even if the page just validated the grant.

See the [two-pool transaction test](pgapproval/replay_test.go). For the [MCP adapter](../../mcp/README.md), construct the feed service with `NewForAudience(pool, resourceURL)`. Configure the review page application ID as `feed-app:` followed by that exact URL. Keep the human session audience separate. Use `Prepare` before review, `CheckApproval` before dispatch and `Resume` inside the action handler.

## PostgreSQL outbox and job queue

Apply `pgevent.HeadSchema` before `pgevent.EventSchema`, then `pgjob.Schema` and `pgjob.DueIndex`. Keep the same search path on every connection. Each statement is a separate migration. Give `Topic.Publish` and `Queue.Enqueue` the same transaction as the business write. Lock business rows first, then publish streams in ascending order. On any error roll back the whole transaction. An event ID and sequence are provisional until commit.

Use `Subscribe` with a durable cursor per reader. Save a cursor only after successful processing and deduplicate by event ID. A dedicated pgx connection can receive empty wake-up hints from `Listen`. Cancel its context, wait for the channels to close and close the connection on shutdown. Polling covers lost notifications. Each page holds up to 32 events of at most 1 MiB of JSON each. Size decoded values and concurrent reads separately. Use `Topic.Prune` in bounded transactions, and preserve head rows. On `ErrGap` reauthorize and read a fresh snapshot and `Topic.Head` in the same REPEATABLE READ transaction.

`Topic.Publish` stores only the W3C `traceparent` from its context alongside each event; trace state and request context values are not persisted. `Subscribe` gives each receive attempt a new child span in that trace, including retries after a callback error. `Topic.Snapshot` runs the supplied authorization callback before the snapshot reader and returns the stream head from the same caller-owned REPEATABLE READ transaction. Resume after that watermark so events committed after the snapshot remain replayable. Existing `wire_events` tables need an explicit migration such as `ALTER TABLE wire_events ADD COLUMN traceparent text NOT NULL DEFAULT '' CHECK (traceparent = '' OR octet_length(traceparent) = 55)` before using the updated adapter.

Workers claim across the entire queue. Use a separate schema for independent trust domains. Use one stable scope, key and original schedule per occurrence. Keep worker retry settings consistent. Renew a live lease before expiry and pass its generation to `Ack` or `Fail`. Stop work on `ErrLeaseLost`. A crashed worker can leave a completed external effect without an acknowledgement. Use a stable downstream idempotency key and reconcile uncertain outcomes before retry. `Stop` marks a terminal failure. The queue records fixed failure categories. Hosts own recurrence and retention.

For ordered work, use only `ClaimOrdered` on a dedicated queue. A locked, leased or delayed head blocks its scope until completion or terminal failure. Other scopes continue. Commit keys in increasing byte order within a scope. The [summary worker](examples/feedcommit/summary.go) uses a hashed tenant/feed scope and a fixed-width outbox sequence under the same transaction lock. Drain old workers and their pending jobs before switching from raw post IDs to the v1 envelope. The queue schema is unchanged.

Run one `Service.RunSummaries` per worker. Pass a channel for optional post-commit wake-ups or nil for one-second polling. Close the drain channel and wait for return before closing the pool. On a hard deadline cancel the context. Each 30-second attempt has a fresh child span and a one-minute lease. The callback must honor cancellation, use its own credentials and deduplicate by tenant and post ID. The [process recovery test](examples/feedcommit/summary_test.go) kills a process after an independent SQL effect and proves one effect across redelivery. This guarantee depends on the effect store enforcing that key.

## Replica recovery and examples

- [Feed commit](examples/feedcommit/feedcommit.go) combines approval, replay, a feed insert, a durable event and a scheduled job in one transaction. The example assumes a verified principal with tenant-wide feed write access and a trusted approval reference. Its [two-pool test](examples/feedcommit/feedcommit_test.go) checks one of each effect after a race and after a lost acknowledgement. The test drives the review page through a Go HTTP mux with a fixture app session and real PostgreSQL grant revisions.
- [Signed callbacks](examples/webhook/webhook.go) use SQLite and a fake payment provider with no guaranteed deduplication lifetime. The pending row doubles as durable work. `Attempt` reserves dispatch before calling the provider. Even a crash before sending can require manual reconciliation. An unknown outcome stops retries with `pgjob.ErrStop`. Resolve it by lookup, signed callback or manual review. Production integrations need a provider-specific signature format and key rotation. For an existing example database, stop old workers, add the `dispatched` column from `Schema` and mark **all** pre-existing intents dispatched before restarting. Reconcile pending rows individually.
- [Replica cache](pgcache/pgcache.go) uses the event tables. Pass every affected scoped object and list key to `pgcache.Publish` in the write transaction, after locking the application rows. Allocate one local backend per replica. In a REPEATABLE READ snapshot read `pgcache.Watermarks`, then reset and run `CatchUp`. Call `Cache.Run(ctx, time.Second)` on every replica to catch up immediately and poll at most once per second; notifications may shorten the delay but cannot replace polling. Treat a returned error as a failed runner and restart it with supervision. A failed catch-up distrusts the replica, so it bypasses cached values until recovery. Call `Disconnect` on loss of the notification source. After a retention gap repeat the snapshot sequence.
- The one-second bound applies while PostgreSQL and the poller remain available and each catch-up completes within its interval. A database outage or stalled query can extend recovery; the cache fails closed for reads while untrusted. Independently authorize private reads and read authoritative state directly where even this bounded staleness would be unsafe. Cache keys are stored in the event log, so use opaque scoped identifiers and keep secrets and personal data out of them.

## Verification

Run `go test -count=1 ./...` here for local tests including real SQLite files. The [database CI job](../../.github/workflows/root.yml) supplies disposable PostgreSQL 17 and MySQL 8.4 instances, sets `WIRE_POSTGRES_DSN` and `WIRE_MYSQL_DSN`, and enables `WIRE_TEST_MIGRATIONS=1`. Use only clean, disposable databases. Tests create tables, terminate their own transaction connections and deliberately leave a failed MySQL migration for inspection. Discard those databases after the run.
