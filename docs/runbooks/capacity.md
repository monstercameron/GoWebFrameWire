# Capacity and overload

Set request, stream, socket and byte budgets from measured application traffic. Begin with one attempt per outbound call. Bound admission queues and deadlines; scale only after identifying whether the bottleneck is CPU, database pool, upstream, active streams or queued bytes.

Cap the HTTP/2 frame size on services behind the tunnel. For each open call, Go's HTTP/2 client keeps a write buffer as large as the service's advertised frame limit, up to 512 KiB. grpc-go advertises 16 KiB. A `net/http` service advertises 1 MiB unless you set `Server.HTTP2 = &http.HTTP2Config{MaxReadFrameSize: 16 << 10}`. In a local run with 4,000 open calls, this setting cut one Wire instance's peak memory from 2.11 GiB to 333 MiB.

At overload, preserve readiness only if the replica can serve its declared profile. Let admission reject excess work; avoid increasing queues without measuring latency and memory. Reduce rollout concurrency, shed optional work, and protect database recovery headroom. Do not retry uncertain writes automatically.

Watch p50/p95/p99 latency, in-flight calls, queue wait/rejections, active sockets/streams, queued bytes, DB pool wait, error/status codes, CPU, memory and retry budget. Trigger action on sustained SLO breach or any unbounded growth; thresholds belong to the service SLO and are not supplied by Wire.

Evidence: [`TestSharedCapacityAndQueueDeadline`](../../wire/policy_native_test.go), [`TestWireLocalPressureSoak`](../../wire/rehearsal_native_test.go), and [budget guidance](../budgets.md). CI's short pressure fixture is not a sustained-load qualification (#63 remains open).
