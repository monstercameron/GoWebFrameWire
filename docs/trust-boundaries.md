# Trust boundaries and data handling

**A04 decision record · proposed v1 contract · synthetic examples only**
**Scope:** Wire `0.1.0-draft.3`, Go `1.28rc1`, Werks `v1.10.0` API baseline.

This record makes the identity and data-flow choices needed by [the API
proposal](api.md), [the v1 acceptance plan](v1.md), and [MCP and SSR
proposal](mcp-ssr.md). It describes required behavior; it does not claim that
Wire or its providers implement it. All names and URLs below use reserved
`.test` domains and are not credentials.

## HTTP boundary on main

Install `wire.WithBoundary` once on an application server. List the external hosts, public origins and exact CIDRs of proxies that replace forwarding headers at ingress. An empty trust list uses the socket peer. Werks resolves the peer before Wire checks the allowed host and origin. Access records distinguish `direct`, `trusted_proxy` and `ignored_forwarding`. The public origin must pass validation before it appears in a record. Malformed forwarding chains produce a 400 with a request ID and no forwarded values. Client IP logging defaults off. If enabled, set retention and access rules for those addresses in the collector.

Downstream handlers receive the resolved `Host` and a private copy of headers without `Forwarded`, `X-Forwarded-*`, `X-Real-IP`, `X-User-ID`, `X-Tenant-ID` and the user, email and groups fields of `X-Auth-Request-*`. Application-specific headers never grant authority. Keep using `app.PeerFrom` for attribution and `identity.From` for authorization. The socket's `RemoteAddr` remains intact. When using `boundary.New` as an external middleware instead, log its early rejections at the outer layer.

## Synthetic trust fixture

Use these exact values in fixtures so tests can distinguish principals and
audiences without secrets:

```text
app                 feed
canonical app URL   https://feed.example.test
trusted issuer      https://id.example.test/
app audience        https://feed.example.test/app
MCP audience        https://feed.example.test/mcp
service audience    https://writer.internal.example.test/rpc
allowed browser     https://feed.example.test
tenant              tenant-north
subject             user-alice
verified client     assistant-demo
session/grant       grant-syn-0042
read scope          feed:read
write scope         feed:write
read tool           feed_read
write tool          feed_post
operation           feed.post
resource            post-syn-0081
request ID          req-syn-0007
approval reference  approval-syn-0031
```

The app and MCP audiences are distinct even on the same host. The service
audience is separately configured by the receiving service. Startup owns all
expected audience values; no request header, host, path, claim, or tool input
chooses one. A token for the app is not an MCP token, and an MCP token is not
accepted by ordinary RPC. MCP bearer tokens have exactly the MCP audience.
Only the configured issuer may authenticate these fixture principals.

## Boundary allowlist

At every hop, pass only the listed fields needed by the next decision. “Deny”
means stop before disclosure, body processing where possible, or side effects.
Resource ownership and revision are checked against authoritative service
state, never inferred from a caller-supplied identifier.

| Boundary | Allowed fields | Never cross this boundary | Denial and audit |
| --- | --- | --- | --- |
| Browser → app cookie adapter | Cookie credential; `Origin`; `Sec-Fetch-Site`; bounded route and form input; request ID | Cookie value in logs, traces, HTML, hydration, tool input, or downstream service headers | Missing/invalid credentials: 401 on protected access; unsafe cookie request without origin evidence: 403. Audit outcome and request ID only. |
| Browser/native caller → bearer adapter | Authorization credential; configured expected audience; bounded request; request ID | Bearer value in logs, traces, browser state, SSR output, or forwarded downstream | Missing/expired/wrong issuer/wrong audience/revoked: 401 before admission. An unavailable verifier: 503. Record safe reason class only. |
| Proxy → app | Direct peer address by default; forwarded address/host/scheme only from explicitly trusted proxy hops; validated public origin; request ID | Untrusted forwarding headers as identity, origin, scheme, or rate-limit input; raw URL/query in logs | Forged or malformed trusted metadata fails closed. Unknown host never selects another tenant. Record proxy trust decision and outcome, not raw headers. |
| App → typed service | Verified `Issuer`, `Subject`, `Tenant`, `ClientID` when verified, `Audience`, `Scopes`, `GrantID`, `Revision`, `Delegated`, `ExpiresAt`; server-owned operation; requested resource key and expected revision | Raw credentials; caller-selected operation identity; unverified tenant/owner; unrelated claims | Missing/invalid identity 401; explicit policy denial or cross-tenant resource 403; unavailable/zero policy outcome 503. Audit operation, scoped actor IDs, resource ID where permitted, and result. |
| App → worker/service | A short-lived service credential authenticated by the receiver for `https://writer.internal.example.test/rpc`, plus bounded job ID and payload | Serialized `Principal` as authority; parent cookie/bearer; ambient app identity; credential in job payload | Receiver verifies its own audience and authorization. Missing or invalid service identity 401; provider unavailable 503. Jobs without credentials or explicit revalidated delegation fail closed. |
| App → delegated agent/tool runner | Child context from `Delegate`; same issuer, subject and tenant; verified client; narrower scopes and expiry; grant ID; registered tool and bounded projected args | Parent credential; direct user context; broader scopes; client assertions as identity; arbitrary procedure access | Direct context, expired/revoked grant, cross-tenant access, or missing scope: deny (401 for unauthenticated, 403 for insufficient authority). Audit verified user, client, grant, tool, outcome and time. |
| Service → hydration/browser | Explicit browser-safe projection only: for this fixture, `post-syn-0081`, display text, public author label, and public revision; only when the route policy permits it | Principal, scopes, grant/session IDs, credentials, private claims, internal errors, other-tenant data, approval reference, service metadata | Projection failure or protected loader denial preserves its status; no partial protected boot data. Personalized HTML and boot state are `private, no-store`. |
| Service/cache → caller | Cache key includes app, tenant, verified issuer/subject or session, authorization revision, operation, and relevant route inputs; cache value is the already-authorized projection | Cross-scope key reuse; policy check only inside a cached callback; cached failures or stale fills | Recheck access before a hit. Incomplete scope bypasses private cache. Miss is not an error; provider failure is 503; stale or cross-tenant result is discarded and audited as a safe cache disposition. |
| MCP adapter → model/client | Explicit `feed_read`/`feed_post` schemas and bounded projected result; only reviewed editable fields, e.g. `PostDraft.Body`; operation and safe correlation ID | Raw app principal, credentials, private claims, internal errors, unprojected shared-struct fields, other tenants’ records, approval/continuation URL or state | Invalid protocol input is a protocol error; tool execution denial/failure is an `isError` result. Missing scope is 403 `insufficient_scope`; wrong/missing credential 401. Audit tool, verified client/user, tenant scope, outcome and time. |
| Approval page → commit service | Authenticated same user; CSRF-protected explicit POST; opaque approval reference; exact reviewed post, target, client and operation binding; current revision | Authority from opening a URL, echoed state, model `accept`, browser execution mode, or replaceable tool arguments | Expired, altered, canceled, consumed, or mismatched approval fails before callback and writes nothing. Recheck resource access and revision in the write transaction. Audit decision and final outcome, not approval URL/state. |
| Operator → status/audit view | Explicit operator permission and app scope; bounded status snapshot; tenant-scoped user/client/tool/outcome/time when authorized | Tokens, cookies, payloads, raw URLs, approval state, cross-tenant records, unrestricted diagnostics | Missing identity 401; missing permission/scope 403; stale required provider status 503 where readiness depends on it. Audit access to sensitive reports and redact output. |
| Developer → development MCP | Local development diagnostics and workspace operations on stdio or separately protected loopback | Production identity, production listener route, production data, `fw_` tool access to production, inherited production cookie | Any production mount or proxy route to the dev listener is rejected at startup/check. No production audit authority is implied by developer access. |
| Any component → logs, traces, metrics | Request/trace correlation IDs; bounded app/route/operation labels; duration, attempt count, admission/cache outcome, queue pressure and final status | Secrets, cookies, bearer tokens, raw query strings/URLs, payloads, private claims, approval links/state, identity in metric labels | Redact before every sink. Diagnostics and security audit are separate and separately permissioned. Report sink failure/drop counts; durable audit-required operations fail if audit acknowledgement is required but unavailable. |

HTTP origin validation, cookie CSRF protection, and WebSocket Origin checks
are separate controls. An absent `Origin` may be allowed only for an explicitly
configured authenticated non-browser client policy; a supplied invalid Origin
is 403. Never treat client metadata as proof of a user or client identity.

## Delegation, revocation, and retention defaults

- `Delegate` accepts only a live verified user context and a server-managed
  grant. The returned child keeps the same issuer, subject, and tenant, adds a
  verified client, narrows scopes, and cannot outlive the parent session or
  grant. Nested delegation cannot clear `Delegated`. A client ID alone is not
  delegation.
- **Revocation target: at most 5 seconds** from committed grant/session
  revocation to denial of new calls and protected delivery on every instance.
  A socket binds one session revision. Check revocation at admission and at
  delivery; purge queued protected messages and close the affected stream on
  expiry, revision change, or revocation. Do not interrupt another session on
  a multiplexed connection. If revocation state is unavailable, protected
  calls and delivery fail closed with 503 and no queued protected bytes leave.
- Credentials exist only for request/handshake verification in memory and are
  never persisted by Wire. Session/grant authority remains in its owner’s
  store until revoked or expired. Suggested delegated grant and approval
  lifetime is **5 minutes maximum**, with one use for a mutating approval.
- Personalized HTML and boot data: `private, no-store`; browser persistence:
  none by default. Private data cache: bypass by default; an explicitly
  enabled, fully scoped entry has a **30-second maximum TTL** and is still
  checked against current authorization before use. Public, identity-free
  cache policy is separately configured.
- Diagnostic logs and traces: **7 days maximum** by default. Security audit
  records: **30 days minimum** by default, with access restricted to authorized
  operators; production policy may retain longer. The collector owns rotation
  and deletion. Audit records contain no credential, payload, raw URL, or
  approval continuation state. These durations are proposal defaults, not
  statements about a deployed collector.

## Synthetic defensive test scenarios

Run these as deterministic fixtures with fake time, provider outcomes, two
instances A/B, and seeded marker strings (for example `SYN_COOKIE_001`,
`SYN_BEARER_002`, `SYN_APPROVAL_003`). Markers are test data, never usable
secrets. Each case asserts both the response/side effect and that forbidden
markers are absent from HTML, hydration, cache output, logs, traces, and tool
projections.

| Scenario and synthetic input | Required result |
| --- | --- |
| Cross-tenant lookup: verified `tenant-north/user-alice` requests `post-syn-0081`, whose authoritative owner is `tenant-south` | 403; no post fields, cache value, hydration data, or tool result disclosed; no write. Audit denied operation with scoped IDs. |
| Expired/revoked grant: `grant-syn-0042`, `feed:write`, expired at fake time or revoked on A while B streams | New call denied; B stops protected delivery within 5 seconds of revocation commit and drops queued messages; unrelated session stream remains live. No approval bypass. |
| Forged identity metadata: direct peer sends `X-Forwarded-For: 203.0.113.9`, `X-Forwarded-Host: feed.example.test`, and a forged tenant header | Ignore untrusted forwarding and tenant headers; use direct peer and verified principal. No spoofed attribution or tenant access. Audit trust rejection without raw header values. |
| Misrouted app token: token issued by `https://id.example.test/` for `https://feed.example.test/app` sent to `/mcp` | 401 before MCP discovery/tool admission; no cookie fallback and no token forwarding. Reverse direction (MCP audience to ordinary RPC) also returns 401. |
| Wrong issuer/audience: provider returns allow but `Issuer` or `Principal.Audience` differs from configured expected values | Wire rejects before admission with 401; no handler invocation. Empty audience configuration fails startup. |
| Unapproved delegated write: `assistant-demo` invokes `feed_post` with `feed:write` but no invocation-bound approval for `feed.post` and `post-syn-0081` | 403/tool `isError`; transaction and business callback do not run. Opening approval URL or altering echoed args changes nothing. |
| Direct context passed to agent runner: authenticated app principal has `Delegated=false` | Tool dispatch rejected before `rpc.Invoke`; a first-party client ID does not change this. Audit safe denial. |
| Unsafe cookie request: cookie plus missing `Origin` and `Sec-Fetch-Site`, or supplied `Origin: https://evil.example.test` | 403 before unsafe action; no body-dependent write. Explicit authenticated non-browser exemption applies only when configured. |
| Hydration/cache bleed: cache warmed for `tenant-north`, then same route/key requested as `tenant-south`; add `SYN_BEARER_002` to claims and `SYN_COOKIE_001` to request | No cross-scope hit; access rechecked; personalized document is no-store. Seed markers absent from boot JSON, deferred chunks, persisted browser state and rendered HTML. |
| Shared-struct projection expansion: add synthetic private field `InternalNote: "SYN_PRIVATE_004"` to a post result | Neither hydration nor MCP schema/result exposes it until the reviewed projection explicitly allows it. Schema drift test fails closed. |
| Provider/policy unavailable or zero outcome | Protected operation returns 503 and invokes no business callback; it does not become public or anonymous. Audit provider failure without sensitive error details. |
| Cache provider failure, stale fill, or incomplete key scope | Provider failure returns 503; stale fill is discarded; incomplete private scope bypasses cache. Never return another caller’s in-flight result. |
| Log and audit redaction: request contains all three seeded markers and a raw query `?email=alice@example.test` | No marker, credential, raw URL/query, payload, or email appears in logs/traces/metrics. Sensitive audit view is operator-gated; durable audit failure blocks success only when the operation requires acknowledged audit. |
| Development/production separation: dev MCP proposes `fw_drive` or is routed from a production host | Startup/check rejects the mount or route. Developer diagnostics cannot authenticate to production MCP or acquire production data. |

## Evidence status

These are design decisions and test vectors for A04. The APIs and behaviors
referenced above remain proposals where the linked documents say so. Several
component tests exist, but no single run proves every scenario or the full
production deployment. The coverage map below distinguishes tested paths from
remaining integration work. No broader security claim is implied by this
document.

### Executable coverage map

| Boundary | Executable evidence | Remaining limit |
| --- | --- | --- |
| Proxy identity and host/origin | `boundary/boundary_native_test.go`, `peer_native_test.go` | No production ingress was exercised. |
| Tenant policy and delegated approval | `auth_native_test.go`, `mcp/action_test.go`, `providers/sql/examples/feedcommit/` | Full provider and two-instance business flows require the database CI job. |
| Grant revocation and protected delivery | `delivery/delivery_native_test.go`; `providers/sql/pggrant/grant_test.go` uses two pools and a guarded stream | CI PostgreSQL jobs [156468772503](https://github.com/monstercameron/GoWebFrameWire/actions/runs/50707033865/job/156468772503) and [156470845527](https://github.com/monstercameron/GoWebFrameWire/actions/runs/50707679872/job/156470845527) passed `TestPostgresRevocationStopsSecondInstanceStream`, observing 2.638 ms and 4.215 ms from revoke start to protected-frame denial. These are single samples, not worst-case guarantees. Independent browser clients and unrelated multiplexed sessions are not covered. The integration is skipped locally without `WIRE_POSTGRES_DSN`. |
| Tool projection and safe errors | `mcp/server_test.go`, `mcp/query_test.go`, `mcp/action_test.go` | Does not establish every possible future shared-struct schema change. |
| Operator reports, audit and diagnostics | `operator/status_native_test.go`, `wire/telemetry_native_test.go`, `audit/audit_native_test.go::TestBeforeAcknowledgesBeforeEffect`, `audit/audit_native_test.go::TestSlogSinkRecordsSafeAuditFieldsWithoutCredentials`, `trace/trace_test.go` | `audit.RecordDenied` records denial events; `audit.Before` acknowledges privileged attempts before effects. The slog sink is concrete and locally tested; no deployed audit collector or external trace exporter was exercised. |
| Session isolation and cancellation | `tunnel/tunnel_native_test.go::TestRevokeSessionClosesOnlyMatchingTunnel` | One verified principal is bound to each tunnel connection. Per-call authorization metadata cannot replace that principal; a second principal's bearer metadata is rejected, and calls on the original connection remain bound to its authenticated session. A revoked connection is canceled while another user's separate connection remains usable. |
| Hydration and private cache | `render/scope_native_test.go`, `cache/cache_test.go`, `fragment/submit_native_test.go`, `session/identity_browser_test.go::TestBrowserPrivateDataDoesNotCrossLogoutIdentity` | Chromium tests private no-store responses, fragment isolation, logout cookie removal, and history navigation between Alice and Bob in one persistent profile. This fixture does not model a full Werks SSR hydration application. |

These are component and provider tests, not an end-to-end proof of every
synthetic scenario. Keep the remaining integration gaps explicit.
