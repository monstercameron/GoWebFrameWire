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
