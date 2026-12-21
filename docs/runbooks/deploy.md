# Deploy, roll forward and roll back

1. Record the Wire, Werks, Widgets and application SHAs; verify the [support matrix](../support-matrix.md). Check configuration before binding: `fw check --wire .\wire.json` (use the deployment's actual manifest path). Stop if the binary, schema or browser assets are outside the qualified tuple.
2. Apply only reviewed additive migrations. Retain the previous binary and immutable browser assets. Deploy one replica, then check readiness, protected status, one authorized request and one denied request before proceeding.
3. Roll replicas one at a time. Withdraw readiness and drain the old replica before stopping it. Watch request errors, active streams, queue rejections, migration ledger and client reload responses.
4. On regression, stop rollout. Return to the previous binary only if it can read the current schema and stored encodings. Keep additive schema changes. If data compatibility is unknown, fence writes and use a reviewed forward repair or isolated restore.
5. After each rollback/forward action, check readiness, authorized and denied calls, existing browser sessions, replay receipts and job counts. Record UTC, SHAs and redacted trace IDs.

Evidence: [`TestWireTunnelCancellationTraceAndDrain`](../../tunnel/lifecycle_native_test.go) checks tunnel lifecycle; it is not a live rolling-deployment drill. No completed production rollback drill is claimed (#65 remains open).
