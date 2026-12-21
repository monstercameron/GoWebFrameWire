# Linux tunnel pressure reference

`go run ./internal/loadref/cmd` runs the two-process reference workload. Each
instance is a separate copy of the driver, serves a real Wire tunnel on TCP,
and exposes private process counters on a separate local endpoint. The parent
driver routes WebSocket upgrades through a local reverse proxy and samples
`/proc` and each instance's runtime counters.

The full workflow profile uses 500 WebSockets and 8 long-lived bidirectional
streams per WebSocket on each instance. The command's local duration defaults
to 2 minutes; workflow dispatch defaults to 30 minutes. The hosted nightly job
is limited to 5h45m. A continuous 24-hour result needs a longer-running Linux
runner. This driver does not claim PostgreSQL recovery, revocation, frame
boundary, CPU percentage, or the documented unary and stream startup latency
evidence. Full-reference mode fails when those checks are missing.
