# Defensive review: F03 parser and release boundaries

**Scope:** source review of Wire at the parent commit for issue #64, plus fuzz
coverage added in this change. This review is not a penetration test or a
release security certification. No confirmed exploitable vulnerability was
identified in the reviewed paths. Fuzz runs and source checks are recorded in
the pull request checklist and must be updated with CI evidence.

## Review findings

| Area | Finding and evidence | Owner | Remediation / rerun |
| --- | --- | --- | --- |
| Configuration | `config.Decode` is strict about duplicate and unknown keys and bounds document size. Secret references are parsed without resolving them during decode. | Wire config maintainers | Keep `FuzzDecode` and `FuzzParseSecretRef`; rerun both after changes to decoding or reference syntax. |
| Routing and origins | Gateway host normalization rejects ambiguous authority syntax and is idempotent for accepted hosts. Boundary origins require HTTP(S), no user info/query/fragment and canonical authority. | Wire gateway maintainers | Keep host and origin fuzz targets; rerun routing and trusted-proxy tests when authority handling changes. |
| Tunnel framing | The nested native fixture fuzzes frame, OPEN, trailer and length-prefixed message decoders with a 1 MiB decoder limit. Werks v1.14.2 preserves flags at the public codec layer; Wire must continue enforcing protocol policy at the bridge boundary. | Wire tunnel and Werks grpcws maintainers | Rerun the native decoder fuzzer and tunnel admission tests on either dependency update. Do not treat decode success as authorization. |
| Cursor and tenant boundary | Store cursors are authenticated and bound to query, tenant, principal and expiry before continuation SQL. The added fuzzer exercises malformed token input only; authorization still depends on caller-supplied verified scope. | Wire store maintainers and application owner | Preserve cross-tenant rejection tests. Rerun store fuzzing after cursor format, MAC, expiry or scope changes. |
| Replay and retries | Wire’s retry helper defaults to one attempt and requires explicit replay safety and a shared budget for retries. It cannot establish whether a remote write committed after a connection failure. | Calling application owner | Keep uncertain write outcomes explicit; verify application idempotency and durable replay records separately. |
| Audit and diagnostics | Audit effect execution is gated on sink success. The API separates audit data from diagnostic logging; source review cannot prove that application sinks redact their own fields or that retention is configured correctly. | Application operator | Review each configured sink and retention policy. Rerun audit sink-failure and redaction tests when fields or exporters change. |
| Connection pressure | The existing pressure test proves one slow client stream can retain bounded credits while a fast stream progresses, and checks release on reset, cancellation and disconnect. It does not prove idle/active subscription load, rolling restart, recovery, per-socket memory, or the 24-hour reference envelope. | Wire release owner | Treat issue #63 as partial until the reference feed and two-instance fixture are available and the documented three-run soak is archived. |

## Limitations

The review did not exercise a production ingress, cloud identity provider,
database outage, browser fleet, multi-tenant production dataset or 24-hour
soak. A clean fuzz run means only that the tested inputs did not expose a
failure during that run. It does not prove absence of parser bugs or security
issues. Any suspected sensitive issue must be reported privately to the
coordinator, not added to public issue or pull request text.
