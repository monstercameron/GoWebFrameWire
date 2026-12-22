# Linux tunnel pressure reference

`go run ./internal/loadref/cmd` starts two Wire instance processes and drives
WebSocket tunnel load through a local reverse proxy. The parent measures the
client side and samples each instance's `/proc` counters and private metrics.

Environment:

| Variable | Meaning |
| --- | --- |
| `WIRE_LOADREF_DURATION` | Measured window, at least 30s. Default 2m. |
| `WIRE_LOADREF_CONNECTIONS` | Workload WebSockets per instance. Default 500; the budget is 500. |
| `WIRE_LOADREF_REQUIRE_REFERENCE` | `1` fails the process unless every check passes and the run is reference-marked. |
| `WIRE_LOADREF_RESULTS` | Path for the raw result JSON (also printed to stdout). |
| `WIRE_LOADREF_COMMIT` | Overrides the commit recorded from `git rev-parse HEAD`. |

## What is measured

Each instance is a `wire.Server` with an authenticator, serving a
`tunnel.Bridge` at `/_fw/grpc-ws`. Its HTTP/2 TLS echo backend runs in a separate
process, so memory and CPU figures cover Wire alone. It advertises 16 KiB HTTP/2
frames, as grpc-go does; see the capacity runbook. The fixture
mounts the bridge itself because Wire exposes no public revocation hook;
`RevokeSession` is reached only through the bridge.

Per instance the workload holds 500 WebSockets with 8 bidirectional streams
each (4,000 streams). Each stream exchanges a 1 KiB message per second and
reopens after 15 to 25 s so that OPEN-to-first-byte startup is sampled at full
stream count. The driver reopens a stream before the server has always released
the old one, so the 8-stream cap refuses some OPENs. These are counted in
`admission_rejections` and retried after 20 ms, and startup latency includes the
retries. The same status after a stream has replied counts as a failure.
The startup budget applies to every OPEN. `startup_steady` and
`startup_reconnect` split the same samples, to show how much of the tail comes
from clients reconnecting after a restart.
Schedule, as fractions of the duration:

- 0.05 to 0.40: one stalled reader per instance (sends, does not read) next
  to fast readers on the same socket. Queue peaks and credits are recorded.
- 0.30: revocation of a separate grant on a few revocable sockets per
  instance; the commit-to-last-delivery time is measured on the client.
- 0.50 and then 0.70: rolling restart of instance A, then B. The child reports
  readiness withdrawal, stream drain (bounded at 38 s), and join; the parent
  measures ingress withdrawal and how long each affected client takes to resume.
- After the window: clients close, and the instances are polled until
  goroutines return to their post-start baseline and the queue is empty.

A call that never answers must end within the 2 s RPC deadline. When the run is
longer than 260 s, each instance also carries one quiet stream, one stream that
sends every 5 s, and one socket whose only call has finished while its client
keeps pinging. They run beside the workload and must end by 60 s, stay open, and
close by 120 s. A shorter run reports both idle rows as `missing`. The tunnel is
configured slightly inside each budget (1.9 s, 55 s and 115 s).

A frame probe on a separate connection sends a payload at the 16 KiB limit
and one byte over it, and records whether the tunnel or the service rejected it.

CPU percent is `/proc/<pid>/stat` ticks over the trailing 5 minutes, or the
whole run when shorter (`window_kind` in the result), against an 8-vCPU
allocation. This host has no cgroup CPU cap, so the number is a computed
share, not a throttled reading.

## Host load and contended timings

`/proc/loadavg` is recorded at the start and end of every run
(`load_average_start`, `load_average_end`). If the 1-minute load exceeds the
logical CPU count at either end, the run sets `timings_contended: true`, is
marked non-reference, and its latency and throughput figures must be read as
measured on a contended host. Budgets and code are never adjusted in response.

## Reference marking

A result is `reference: true` only on `linux/amd64` with 8 logical CPUs, a
measured run of at least 24 hours, and 500 connections per instance, with a
clean working tree. Otherwise it is non-reference and carries the reasons.
Full-reference mode (`WIRE_LOADREF_REQUIRE_REFERENCE=1`) exits non-zero when
any check fails, is missing, or the run is not reference.

## Not measured

These rows of `docs/budgets.md` are reported as `missing` and fail
full-reference mode:

- PostgreSQL recovery after a 30 s interruption. The fixture has no PostgreSQL
  authority. A SQL driver would enter the root `go.mod`, which this package must
  not do, and a `psql` subprocess would not exercise Wire.
  `TestTwoInstancesRecoverFromDatabaseOutage` in `providers/sql` covers the
  behavior without this load.
- Per-stream and per-socket queue high-water marks. The public `QueueBudget`
  exports only the app-wide peak and rejection count.
- Revocation lease and fallback refresh, outbox
  retention, job lease, retry and replay, old-build grace, and render
  admission and latency: no scenario exercises them.

A 24-hour continuous soak is not run here. GitHub-hosted runners stop at six
hours, so the nightly job cannot produce reference evidence.

## Tests

`go test ./internal/loadref/...` checks the evaluation logic (budget
boundaries, missing-evidence fail-closed behavior, reference rules, percentile
and CPU-window arithmetic). The driver's own tests cover histogram bucketing,
`/proc` parsing and restart-window attribution. They do not replace a real run.
