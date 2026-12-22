# Reference resource budgets

**Status: proposed, unmeasured targets.** These are acceptance thresholds for
the v1 reference deployment, not measurements or claims that the proposed
features work today. No benchmark or interoperability result is implied.
Record a failing result as a failure; change a target only through a reviewed
decision with the before and after evidence. The five-second revocation limit
is the fixed demo requirement.

## Reproducible reference

Use one `c7i.2xlarge` (8 vCPU, 16 GiB) per Wire app instance, Linux
`linux/amd64`, with two app instances and one PostgreSQL authority in the same
region/AZ group. The proposed reference is Go `1.28.0` and PostgreSQL `17.6`.
These are pin proposals, not tested compatibility statements. Before a run,
record the exact cloud image ID, kernel, Go toolchain archive checksum and
`go version`, PostgreSQL image digest and `SELECT version()`, Wire/Werks/
Widgets source commit and module versions, ingress image digest and config,
browser version, and test-driver commit. If a named pin is unavailable, choose
and record one exact replacement before testing; do not silently float a tag.
Keep the evidence bundle and raw samples with the release candidate.

Run app instances A and B behind the selected ingress with TLS enabled. Put the
test driver in the same region and record its machine size. Establish the
connection and stream counts before measuring. Use synthetic records and
payloads, a fixed pseudorandom seed, and a paced workload; report offered and
completed rates, failures, and client-side latency. Run cold-start separately
from steady state. The soak is 24 hours at the stated steady-state envelope,
with a 10-minute ramp and one rolling restart of each app instance. Repeat the
full run three times and retain each result; report median and worst run.

## Proposed acceptance targets

All limits below are per app instance unless marked fleet-wide. `KiB` and
`MiB` are powers of 1024. Percentiles are measured at the client from request
start through complete response, including queue wait. The source column says
how to measure; values are targets until a run proves otherwise.

| Area | Proposed target | Units and scope | Measurement procedure / source | Status |
| --- | --- | --- | --- | --- |
| Concurrent upgraded connections | 500 | connections per instance | Hold 500 authenticated, idle-capable connections open; count accepted and active sockets in server metrics and ingress. | Unmeasured target |
| Concurrent logical streams | 8 per connection; 4,000 total | active streams per instance | Open the stated streams across all connections; count admitted streams, rejections and resets. | Unmeasured target |
| Tunnel frame | 16 | KiB maximum payload per frame | Send boundary frames of 16 KiB and 16 KiB + 1; verify accept/reject before payload-sized allocation using heap profiles and server counters. Header is additional. | Unmeasured target |
| Queued data | 16 per stream; 128 per socket; 64 MiB per app | KiB, KiB, MiB | Stall one reader while a peer remains fast. Sample queue high-water marks and allocations; verify credits return after reset, disconnect and drain. `500 × 128 KiB = 62.5 MiB`, below the app cap. | Unmeasured target |
| Process memory | 2 | GiB RSS per instance | Sample cgroup peak RSS and Go heap/GC metrics throughout soak, including connection, stream and render load. Queue caps are included in, not added on top of, this RSS ceiling. | Unmeasured target |
| CPU | 70 | percent of 8-vCPU allocation, 5-minute rolling average | Collect cgroup CPU usage under the steady workload; report per-instance values and throttling. Burst ceiling: 90% for at most 60 seconds. | Unmeasured target |
| Per-stream / per-socket idle timeout | 60 / 120 | seconds | Keepalive and idle cases: verify a quiet stream closes by 60 seconds and an otherwise idle socket by 120 seconds; active traffic refreshes the appropriate timer. | Unmeasured target |
| RPC deadline | 2 | seconds for reference unary read | Exercise successful and blocked reads; queue time is included and caller deadlines can shorten the server deadline. No automatic retry by Wire. | Unmeasured target |
| Unary read latency | p95 ≤ 200; p99 ≤ 500 | milliseconds, client-observed at 4,000 active streams | Run the fixed synthetic read mix after warm-up; include failures separately and do not omit slow samples. | Unmeasured target |
| Stream startup latency | p95 ≤ 300; p99 ≤ 750 | milliseconds, OPEN to first response byte | Measure on the same tunnel and workload; distinguish admission rejection from successful startup. | Unmeasured target |
| Revocation | ≤ 5 | seconds from committed revocation to last protected delivery on either instance | Timestamp authoritative commit and last protected byte at the observing client. Test wake notification loss, lease expiry, queued output and active writes. Bytes delivered before revocation cannot be recalled. | Unmeasured fixed demo target |
| Revocation lease / fallback refresh | ≤ 5 / ≤ 2 | seconds, maximum validity / refresh cadence | Revoke after a lease is issued, suppress notifications and verify stale authority is blocked at lease expiry; refresh at most every 2 seconds while active. | Unmeasured target |
| Outbox retention | 7 | days from commit | Query oldest retained committed event and exercise an offline cursor at the retention boundary. Older cursors must receive an explicit gap and authorized snapshot path, never silent partial replay. | Unmeasured target |
| Job lease | 30; renew every 10 | seconds | Kill a worker before and after effect; verify fencing rejects a stale acknowledgement and only the current lease renews. | Unmeasured target |
| Retry and replay | retry window ≤ 24; replay record ≥ 7 | hours | Race duplicate operations on A/B, lose commit acknowledgement, and retry at boundary. Keep result through retry window; compare canonical input digest. A late duplicate after record expiry requires permanent business uniqueness or reconciliation. | Unmeasured target |
| Old-build grace | 24 | hours after new build rollout begins | Keep previous hashed assets available and test old and current clients throughout mixed-version rollout. After expiry, return the explicit reload signal; never replay a write. | Unmeasured target |
| Render admission | 16 active slots; queue 64; max wait 250; route deadline 2 | slots, requests, milliseconds, seconds per instance | Saturate eligible render routes; record active/queued/rejected counts and queue time. At queue capacity, reject boundedly; redirects and denied routes consume no render slot. | Unmeasured target |
| Render latency | p95 ≤ 1,000; p99 ≤ 2,000 | milliseconds, eligible buffered render including queue | Exercise the same fixed page/data fixture at the admission envelope. Report shell fallback, timeout and 503 separately from successful render latency. | Unmeasured target |
| Ingress withdrawal / stream drain / worker join | 10 / 40 / 10; total ≤ 60 | seconds per instance | During the rolling restart, mark readiness false, measure ingress withdrawal, stop new OPENs, drain, cancel at the deadline and join owned workers. | Unmeasured target |
| Recovery | ≤ 60 | seconds after a 30-second PostgreSQL interruption | Restore the authority, measure until both instances pass readiness and recover outbox/invalidation cursors without stale protected delivery or duplicate effects. | Unmeasured target |

## Coherence and validation rules

The queue limits compose: `stream queue × streams per socket ≤ socket queue`,
and `socket queue × connections ≤ app queue`. Here 16 KiB × 8 = 128 KiB, and
128 KiB × 500 = 62.5 MiB ≤ 64 MiB. This is a queued-payload ceiling, not an
RSS estimate. As with the tunnel frame, the 5-byte gRPC header is additional.
Werks counts that header against its queue limits, so configure
`MaxStreamQueueBytes` as 16 KiB + 5 and `MaxSocketQueueBytes` as 128 KiB + 40;
500 sockets then need 62.52 MiB, still below the app cap. Measure socket, TLS, Go object, database-pool and runtime
overhead inside the separate 2 GiB RSS ceiling. A queue setting that fits the
arithmetic can still fail the RSS test.

Latency targets apply to the stated workload and cannot be inferred from a
local Go microbenchmark. Revocation's five-second maximum is compatible with
the two-second refresh cadence only if notification or active refresh stops
delivery before five seconds and the lease itself never exceeds five seconds.
Measure the worst observed delay; a percentile does not waive the hard limit.

Reject a reference configuration when any of these hold:

* the revocation window or lease exceeds five seconds;
* per-stream queues multiplied by streams exceed the socket cap, or sockets
  multiplied by the socket cap exceed the app cap;
* the retry window exceeds replay-record retention;
* ingress withdrawal + stream drain + worker join exceeds the total shutdown
  budget; or
* a queue byte budget exceeds the process memory envelope.

`internal/budget` is a small reference arithmetic check for these relationships.
It is not runtime configuration, does not implement a server feature and does
not prove measured resource use. Run `go test ./internal/budget` with the
recorded Go toolchain. A reviewed decision is required to loosen a target;
update this table, the check and the evidence plan together.

Local measurements are recorded in [`budget-local-results.md`](budget-local-results.md).
They cover only an in-process HTTP boundary workload and a shortened soak of
that workload. They do not convert any two-instance Linux reference target in
the table above from “unmeasured target” to a measured result. Wire does not
currently expose one runtime configuration covering all proposed connection,
stream, frame, queue, retry, lease, and recovery budgets.

PostgreSQL CI jobs ran `TestPostgresRevocationStopsSecondInstanceStream` on
two separate commits: [job 156468772503](https://github.com/monstercameron/GoWebFrameWire/actions/runs/50707033865/job/156468772503)
observed 2.638 ms from revoke start to denial of the protected frame;
[job 156470845527](https://github.com/monstercameron/GoWebFrameWire/actions/runs/50707679872/job/156470845527)
observed 4.215 ms. These are functional test samples, not a latency
distribution or proof of the five-second worst-case fleet target.

`TestTwoInstancesRecoverFromDatabaseOutage` in
`providers/sql/examples/feedcommit` exercises the recovery row with two
in-process instances and real PostgreSQL behind a TCP proxy that drops every
connection. The outage starts with a commit whose acknowledgement is lost, and
a grant is revoked while it lasts. It checks readiness, event cursors, cache
trust, revoked delivery and duplicate effects. CI uses a two-second outage; set
`WIRE_OUTAGE=30s` for the length in the table. On 2026-12-21, three local
30-second runs recovered in 1.004 to 1.013 s on PostgreSQL 17.12, on a
contended developer machine. The instances were otherwise idle and shared one
process, and PostgreSQL itself kept running, so this is not reference evidence
and the row stays an unmeasured target.

`TestWorkerLossAtJobLease` in `providers/sql/pgjob` exercises the job lease row
with real PostgreSQL and a separate worker process that renews at a third of
the lease. The process is killed before its effect, killed between effect and
acknowledgement, or suspended until another worker owns the job and then
resumed. CI uses a three-second lease; set `WIRE_JOB_LEASE=30s` for the length
in the table. `TestRenderEnvelopeSaturation` and `TestRenderEnvelopeLatency` in
`render` run one server at the render admission limits. Werks follows a local
redirect during SSR and admits its target, so only a redirect that leaves the
site takes no render slot. These tests ran on a contended developer machine, not
the reference, so all three rows stay unmeasured targets.

## Results record

For each run, attach: exact version tuple and artifact digests; workload
generator and seed; offered load; timestamps; raw latency histogram; CPU, RSS,
heap and queue high-water samples; errors and status counts; revocation and
shutdown timelines; and recovery duration. Until that record exists, all
numerical performance values above remain **unmeasured targets**.

`internal/loadref/cmd` and `.github/workflows/reference-budgets.yml` add a
Linux two-process tunnel workload and archive per-process `/proc` RSS and CPU
time, Go goroutines, shared queue usage, message latency and errors. The
workflow's pull-request mode is a short smoke at eight connections per
instance. Its full mode requests 500 connections and eight streams per
connection. This fixture is still incomplete: it does not test the frame
boundary, measure the documented unary or OPEN-to-first-byte distributions,
calculate the five-minute CPU percentage, perform a rolling restart, or
interrupt PostgreSQL. A full-mode result therefore fails with those evidence
items marked missing; it cannot qualify #11 or #63 by itself.

GitHub-hosted Ubuntu jobs have a six-hour maximum. The scheduled job is capped
at 5h45m to leave room for setup and artifact upload. The required continuous
24-hour run cannot execute on that hosted runner and remains pending a
long-running Linux runner. The hosted machine is also not the proposed
`c7i.2xlarge`; its exact CPU and memory are recorded per run as a replacement
environment and do not change any proposed budget.
