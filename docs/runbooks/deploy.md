# Deploy, roll forward and roll back

1. Record the Wire, Werks, Widgets and application SHAs; verify the [support matrix](../support-matrix.md). Check configuration before binding: `fw check --wire .\wire.json` (use the deployment's actual manifest path). Stop if the binary, schema or browser assets are outside the qualified tuple.
2. Apply only reviewed additive migrations. Retain the previous binary and immutable browser assets. Deploy one replica, then check readiness, protected status, one authorized request and one denied request before proceeding.
3. Roll replicas one at a time. Withdraw readiness and drain the old replica before stopping it. Watch request errors, active streams, queue rejections, migration ledger and client reload responses.
4. On regression, stop rollout. Return to the previous binary only if it can read the current schema and stored encodings. Keep additive schema changes. If data compatibility is unknown, fence writes and use a reviewed forward repair or isolated restore.
5. After each rollback/forward action, check readiness, authorized and denied calls, existing browser sessions, replay receipts and job counts. Record UTC, SHAs and redacted trace IDs.

## Client builds

Keep the previous build's hashed assets on the new release and the new build's assets on the old one, because either can serve a tab the other loaded. Give both releases a [`rollout.Window`](../../rollout/window.go):

| Release | Current build | Tolerated build |
| --- | --- | --- |
| Roll forward | new | old, until the grace period ends |
| Roll back | old | new, until the grace period ends |

After the grace period a call from the old build fails with `grpcws.ReloadRequiredError` in the tunnel or HTTP 426. The client must stop dialing, keep unsent input and ask the user to reload. Never resend a write for the user.

## Failed replica

Traffic moves when readiness fails, but a claimed job stays with the dead worker until its lease ends. Expect up to one lease of delay, 60 seconds for `feedcommit`, and one effect. A caller that lost a reply must repeat the call under the same operation ID.

Evidence: the [rolling update and rollback rehearsal](../../interop/feed/rehearsal/README.md) runs steps 3 to 5 on every pull request with synthetic data, a reference ingress and PostgreSQL 17. It does not cover a managed ingress, more than two replicas or a schema change.
