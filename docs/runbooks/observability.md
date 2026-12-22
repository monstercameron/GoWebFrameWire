# Observability and alerts

Correlate structured logs with request IDs and opaque connection IDs. Use fixed metric labels; never label by user, token, raw URL, payload or arbitrary metadata. Restrict detailed status snapshots to authorized operators. Collectors own encryption, access, retention and deletion; verify those policies independently.

Alert on:

- readiness false or required dependency checks stale;
- elevated HTTP/RPC error rates, especially authorization, unavailable and resource-exhausted outcomes;
- rising request latency, queue wait, admission rejection and DB pool wait;
- active tunnel/socket count or queued bytes nearing configured limits;
- drain that exceeds its deadline or leaves a replica serving after shutdown;
- migration checksum mismatch, restore failure, replication lag or backup age beyond the application RPO;
- audit sink failures, unexpected credential rejection spikes or revoked-session use;
- retries approaching budget, duplicate/reconciliation backlog and job age.

Set numeric thresholds from the application SLO, RPO/RTO and capacity tests. Wire does not define universal thresholds. Evidence: [`TestHealthOptionsWithdrawReadinessDuringDrain`](../../wire/health_native_test.go), [`TestRPCMetricsSettleAfterPanic`](../../wire/metrics_native_test.go), [`TestWriteErrorUsesConfiguredMapperAndSafeHeaders`](../../wire/errors_native_test.go), and [retention guidance](../trust-boundaries.md). Exporter delivery and alert routing are application-owned and untested here.
