# Local budget measurement

**Scope:** one local, in-process HTTP middleware microbenchmark. This is not a
measurement of the proposed two-instance Linux reference deployment in
[`budgets.md`](budgets.md), and it does not validate its connection, stream,
latency, RSS, revocation, or recovery targets.

## Environment

- Date: 2026-12-20
- OS/architecture: Windows ARM64
- Go: `go1.28rc1`
- Machine: HP OmniBook Ultra Laptop 16-bk000, 20 logical processors, 32 GiB
  installed memory
- Workload: direct peer, allowed host, no Origin header, one in-process
  `boundary.New` middleware and a handler returning HTTP 204
- Command: `GOWORK=off go test -run '^$' -bench
  '^BenchmarkNewDirectHTTPBoundary$' -benchmem -count=5 ./boundary`

## Raw results

```text
BenchmarkNewDirectHTTPBoundary-20  316158  4874 ns/op  6950 B/op  26 allocs/op
BenchmarkNewDirectHTTPBoundary-20  289604  3480 ns/op  6949 B/op  26 allocs/op
BenchmarkNewDirectHTTPBoundary-20  352825  4539 ns/op  6950 B/op  26 allocs/op
BenchmarkNewDirectHTTPBoundary-20  353154  3494 ns/op  6949 B/op  26 allocs/op
BenchmarkNewDirectHTTPBoundary-20  282440  3553 ns/op  6949 B/op  26 allocs/op
```

Each row is one Go benchmark run; the benchmark completed successfully. The
observed range was 3.480–4.874 µs/op and 6,949–6,950 B/op. These figures include
`httptest` request and response recorder allocations, so they are not isolated
middleware cost or network latency. The result is a reproducible local data
point only. The reference deployment targets remain unmeasured until the
specified Linux, ingress, database, two-instance workload and soak are run.

## Fixed-duration local soak

- Date: 2026-12-21
- Workload: one in-process `httptest` request at a time through direct-peer
  `boundary.New`, to a handler returning HTTP 204. It is not a TCP listener,
  upgraded connection, RPC stream, or production request path.
- Command (PowerShell):

```powershell
$env:GOWORK = 'off'
$env:WIRE_BOUNDARY_SOAK = '20m'
go test -timeout=25m -run '^TestBoundaryHTTPSoak$' -count=1 -v ./boundary
```

- Result: test passed after exactly 20 minutes with zero non-204 responses.
- Sampling: every 1,024th completed request; P95/P99 are percentiles of those
  sampled per-request durations. `total_alloc_bytes` and `gc_cycles` are Go
  runtime totals for this test process, not RSS or cgroup memory.

Raw test output:

```text
local boundary soak start=2026-12-21T01:58:36Z end=2026-12-21T02:18:36Z duration=20m0.0000406s completed=334651837 failures=0 requests_per_second=278876.52 sampled=326808 p95_ns=6000 p99_ns=27000 total_alloc_bytes=2326013038336 gc_cycles=789549
```

This one-worker in-process soak does not exercise 500 upgraded connections,
4,000 logical streams, frame/queue pressure, ingress, database recovery, or
the Linux reference hardware. Its throughput and latency are not comparable
to the network targets in `budgets.md`.
