# Incident response

1. Assign an incident owner; record UTC start, release and upstream SHAs, affected tenants, and redacted request/trace IDs.
2. For suspected exposure, isolate affected routes and revoke credentials. For elevated errors, duplicate effects or data divergence, stop rollout, withdraw readiness and fence writes/jobs as needed.
3. Preserve protected logs, audit records and database/object versions under the retention policy. Do not export payloads, tokens, raw URLs or connection strings.
4. Determine whether the issue is code, configuration, provider or data. Reconcile uncertain external effects by stable business key before retrying. Restore only into an isolated target and reapply revocations.
5. Resume traffic after authorized and denied requests, readiness, schema, replay state and job counts are checked. Document timeline, evidence, customer impact and follow-up owner.

For private vulnerability reporting, follow [`SECURITY.md`](../../SECURITY.md). Evidence: [`TestWriteErrorUsesConfiguredMapperAndSafeHeaders`](../../wire/errors_native_test.go), [`TestStatusSanitizesTransportErrors`](../../internal/fwbridge/status_native_test.go), and [`TestStatusReadsScopedOperatorMonitorOverTLS`](../../internal/fwbridge/monitor_native_test.go). No incident simulation has been completed.
