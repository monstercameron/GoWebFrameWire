# Drain and shutdown

1. Remove the replica from new load balancing and wait for readiness to become false.
2. Start Wire drain before HTTP server shutdown. `wire.Serve` does this in order for every listener it owns. If the application owns the listeners, call `server.BeginDrain(ctx)`, which blocks for the drain delay; then call `httpServer.Shutdown(ctx)` and `server.Shutdown(ctx)` with the same bounded deadline. Preserve a second fresh cleanup deadline if the first expires.
3. Watch in-flight HTTP/RPC count, active tunnel count, drain state, shutdown deadline and process exit. Do not terminate while owned work remains unless the deadline has expired and the incident owner accepts cancellation.
4. Confirm readiness remains withdrawn, active work reaches zero or deadline cancellation is logged, and the process exits.

Evidence: [`TestBeginDrainWithdrawsReadinessBeforeStoppingAdmission`](../../wire/lifecycle_native_test.go), [`TestShutdownDeadlineCancelsWorkAndRepeatedCallJoinsCleanup`](../../wire/lifecycle_native_test.go), and [`TestWireTunnelCancellationTraceAndDrain`](../../tunnel/lifecycle_native_test.go). These are deterministic tests; production timing must be measured per service.
