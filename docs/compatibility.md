# API ownership and compatibility

**Status: design proposal.** Wire has no supported release yet. Public names in
[`api.md`](api.md) are proposed unless this page explicitly says otherwise.
The root module was introduced under [A01](https://github.com/monstercameron/GoWebFrameWire/issues/7)
with `wire.Chain` as its first small surface. No row below claims a release,
tested Werks floor, or maintainer sign-off. The `v1.10.0` links elsewhere in
the design are references to reviewed source, not a Wire compatibility promise.

## Ownership and evidence

**Maintainer: `monstercameron`.** This assignment covers the Wire API,
transport and provider surfaces. It records repository ownership; it does not
claim independent release approval or upstream ownership.

“Owner” below means the accountable maintainer of the contract. The maintainer
of every Wire module and surface is repository owner `monstercameron`.
Application types,
resource policy, SQL schema and business effects remain application-owned.
Werks owns its hooks and shared RPC contracts; Wire owns its adapters and
provider-neutral contracts; provider modules own their backend details.

## Exact upstream qualification

Run the **Downstream compatibility** workflow with explicit Werks and Widgets
tags or commit SHAs. It creates an isolated Go workspace from those checkouts,
records their commit IDs and the resolved module graph, and fails unless both
framework modules resolve to the requested checkout. It vets, builds and tests
Wire's Go modules and builds and tests the production site against that tuple.
The pull request matrix covers Widgets v0.15.3 and its development branch.
Use the uploaded version tuple artifacts when recording a qualification
result. A second job generates the Werks feed scaffold, applies its SQL file
to disposable PostgreSQL, runs two authenticated server instances against the
same database, posts from a native client, and checks cross-instance delivery
from Chromium after SSR and Wasm hydration. The console browser probe also
checks interrupted stream handling. Local single-process instructions live in
the generated feed README; its in-memory mode is separate from the PostgreSQL
lane.

The `v0.1.0-draft.3` tag provides `wire.Chain`. The development server uses
Werks v1.16.0 for its routed-proxy admission, completion and delivery-check
hooks. Real TLS/HTTP/2 Extended CONNECT server and proxy tests are covered by
[Werks PR #148](https://github.com/monstercameron/GoWebFrameWerks/pull/148),
separate from the released Wire dependency pin. The [contract fixtures](upstream-fixtures.md) distinguish
tested hooks from integration work still required. The [native peer](../interop/native/)
and [browser ingress](../interop/ingress/) test separate transport paths.
Passing both does not establish end-to-end feed delivery.

| Proposed API / symbols (grouped by package) | Maturity and owner | Evidence required before support |
| --- | --- | --- |
| `wire.Chain` | Root Wire, implemented in development | Standard-library order/early-return behavior; `ResponseController`/`Unwrap`, flush, cancellation, trailers, upgrade and `ErrAbortHandler` preservation. No Werks floor. |
| `wire.Server`, `Option`, `New`, `Wrap`, `WithDrainDelay`, `BeginDrain`, `Shutdown`, `WithDrain` | Proposed; Wire lifecycle, with host retaining listener and injected resource ownership | Startup validation; concurrent/repeated drain; withdrawal delay and deadline; admitted work, upgraded sockets, cancellation and join. Werks drain hook and real two-instance rollout evidence. |
| `wire.WithTunnel`, `tunnel.Bridge.RevokeSession`, `tunnel.Config.Logger`, `Server.Protect`, `Server.Authenticate`, `Server.Delegate`; `identity` types and functions: `Principal`, `Resource[T]`, `Outcome`, `Allow`, `Deny`, `Unavailable`, `Unauthenticated`, `Credential`, `NewCredential`, `Credential.Header`, `Authenticator`, `Operation`, `ForProcedure`, `NewOperation`, `Authorizer[T]`, `From`, `Require[T]`, `Admission`, `Delegator`, `WithAuthenticator`, `WithDelegator`, `WithOperation`, `WithPublic`, `WithAdmission`, `WithMethodOperation` | Proposed; Wire owns adapter and provider-neutral identity contract; application owns resource decisions | Credential ambiguity/copying; audience, expiry, tenant and delegation checks; deny-by-default and resource tests across HTTP, SSR, RPC and gRPC; independent CSRF/Origin tests; session revision revocation, same-socket peer continuation and redacted per-OPEN request/connection correlation. Verify the relevant Werks entry hooks. |
| Werks `rpc`: `Descriptor`, `Unary[In,Out]`, `NewBinding`, `Registry.Descriptor`, `Invoke`; Wire `WithRegistry`, `WithMethod`, `WithStreamMethod` | Proposed Werks additions plus Wire adapters; Werks owns registry contract, Wire owns validation/integration | Shared declaration with isolated per-server handlers/policies; foreign/late registration rejection; HTTP, form, upload, SSR and batch parity; local invocation preserves context, middleware and typed results. Hooks #107–109 below. |
| Werks `grpcws`: `Mode` (`UnaryMode`, `ServerStreamMode`, `ClientStreamMode`, `BidiMode`), `Method[In,Out]`, `NewMethod`, `Name`, `Mode`; `Target`, `Route`, `WithTargets`, `WithStreamInterceptor`, `WithQueueBudgets`; Wire method binding options | Proposed Werks contracts; Werks owns descriptors/bridge, Wire owns policy mapping | Codec and method-path fixtures, real native gRPC and browser tunnel, OPEN authorization before dial, status/trailers, cancellation, backpressure, bounds, drain and both CONNECT hops. Hooks #107, #110. |
| `gateway.Gateway`, `Option`, `Upstream`, `New`, `WithUpstream`, `WithTrustedProxies`, `Handler`, `Shutdown`; proposed Werks `app.ResolvePeer` | Optional gateway profile; Wire owns gateway; Werks owns peer-resolution hook | Multi-host routing, trust-boundary spoofing, readiness, per-host limits, upgrade forwarding and graceful shutdown. Real proxy test; hook #106 for `ResolvePeer`. |
| `wire` limits: `LimitOption`, `Scope` (`PerClient`, `PerTenant`, `PerSubject`, `PerAgent`), `Quota.Allow`, `WithLimits`, `WithMethodLimits`, `WithRate`, `WithQuota`, `WithConcurrency`, `WithTimeout` | Proposed; Wire owns policy adapter, Werks owns referenced limiter primitives, app/provider owns shared quota implementation | Key dimensions and isolation, one charge per service operation, queue/deadline accounting, fail-closed provider loss; concurrency and multi-instance quota tests. |
| Optional token contracts `Verifier.Verify`, `Issuer.Issue`, `Refresher.Rotate`, `Revoker.Revoke` | Optional identity-provider profile; Wire owns boundary, provider owns token implementation | Exact issuer/audience, expiry, atomic rotation, challenge consumption, key rotation and cross-instance revocation. Not required to use the core authenticator. |
| `wire/mcp`: `Server`, `Option`, `New`, `Handler`, `WithApprovalPage`, `WithQueryTool`, `WithActionTool` | Optional MCP profile; Wire owns adapter, upstream SDK owns protocol behavior | Pinned SDK interoperability, resource audience/Origin, delegation, explicit tool allowlist, approval and per-agent authorization. |
| Assistant draft contracts `PostDraft`, `DraftRequest`, `DraftEvent`, `Drafter` | Optional application-facing integration; Wire owns only any eventual reusable contract; app owns draft semantics | Late-response and human-edit preservation, stream cancellation and review/undo behavior. No implicit tool or write authority. |
| SSR `RenderPolicy`, `WithRenderPolicy`; HTML `RenderFragment`; htmx `Swap` (`InnerHTML`, `OuterHTML`, `BeforeEnd`, `AfterBegin`, `BeforeBegin`, `AfterEnd`, `Delete`, `None`), `IsRequest`, `IsHistoryRestore`, `Action`, `Target`, `OutOfBand`, `Retarget`, `Trigger`, `Redirect`, `Write`; HTMLeX `Strategy` (`InnerHTML`, `OuterHTML`, `Append`, `Prepend`, `Before`, `After`, `Remove`), `Fragment`, `Action`, `New`, `WithStatus`, `Emit`, `Write`, `Stream` | Optional HTML enhancement profiles; Wire owns adapters, Werks owns render primitive, Widgets/client libraries own rendering behavior | Identity-safe cache variants, escaping/CSS collection, native form fallback, real pinned client tests, chunk ordering, cancellation, no duplicate action and history behavior. Hook #112 for fragment rendering. |
| `store.Cursor`, `Page[T]`, `Reader[T].Read/List`; `cache.Backend[T].Lookup/Publish/Invalidate`, `Revision`, `Cache[T]`, `New`, `Lookup`, `Invalidate`, `Load` | Proposed; Wire owns neutral interfaces/cache behavior, app owns record semantics, provider modules own backend adapters | Contract suite per claimed backend; expiry, invalidation races, cancellation, tenant isolation and bounded memory. No SQL engine is the default. |
| `events.Event[T]`, `Topic[T].Publish/Subscribe`, `Queue[T].Enqueue/Run`, `Stop` | Proposed; Wire owns neutral contracts, provider modules own durable delivery | Ordering, fanout, replay, retention, lease/fencing, restart and two-instance recovery tests for each claimed provider. |
| `replay.ReplayKey`, `ReplayResult`, `ReplayStore.Claim/Complete`; approved actions `Action[In,Out]`, `Approval`, `Store.Replay/Prepare/Pending/Confirm/Cancel/Consume`, `Bind` | Proposed; Wire owns API contract, application owns transaction and authorization, SQL provider owns implementation | Concurrent same-key/same-payload and conflicting-payload races; crash recovery, retention, reauthorization and one committed effect. Hook #111 for Werks replay contract. |
| `wiretest.Authenticator`, `Reader`, `Cache`, `Invoke` | Proposed test support; Wire owns fixtures | Fixtures must exercise real contracts and make unavailable capabilities fail visibly; no mock may count as upstream interoperability evidence. |
| `files.Upload`, `Signer` | Optional object-storage profile; Wire owns neutral upload/signing contract, provider owns storage adapter | Single-use staging, expiry/size/type enforcement, verified immutable object version, reauthorization and cleanup. |
| Errors `ErrorMapper`, `WithErrorMapper`; health `WithRequiredCheck`, `WithOptionalCheck`, `WithDraining`; logging `WithLogger`; `Status`, `Server.Draining`, `Server.Status` | Proposed; Wire owns mapping/status adapter; host owns logger and check resources | Preserve Werks status, field errors and safe headers; required/optional readiness and drain transitions; redaction; bounded observer and status behavior. Verify hooks #106 and #109 where consumed. |

Types used from Werks or Widgets in signatures (including `rpc.Registrar`,
`rpc.Descriptor`, `rpc.Unary`, `rpc.StreamDef`, `rpc.RateLimiter`,
`rpc.ConcurrencyLimiter`, `grpcws.Server`, `grpcws.Method`, `h.Node`,
`h.Item`, `css.Sink`, `fwerr.Code`, `grpcws.Codec[T]`, `grpcws.Interceptor`,
Werks `ServerOption` and `HandlerOption`, and `app` options) remain
upstream-owned.
Wire must use released public contracts and must not copy sibling internals.
Widgets owns widgets, visual components and UI behavior; it is not a Wire
server/API owner.

## Required Werks hooks

These seven upstream issues are dependencies to verify, not evidence that a
hook is implemented. The minimum Werks floor for Wire's currently integrated
required profile is **v1.14.2**, the lowest release the MCP and SQL modules
require. The root module requires v1.15.1, so a build that includes the root
resolves to v1.15.1 by minimal version selection. This is a module compatibility floor, not proof that every hook
below satisfies its full integration guarantee. Per-hook probe floors are
listed where fixtures establish them; blocked guarantees remain blocked until
the relevant release and real contract fixture pass. The upstream tracker is
not itself a version pin.

**Minimum Werks floor: `v1.14.2`.** The probe floors in
[`upstream-fixtures.md`](upstream-fixtures.md) are narrower historical
baselines and do not lower the module floor.

| Werks hook | Wire surface / owner | Minimum Wire profile floor | Required upstream evidence before unblocking |
| --- | --- | --- | --- |
| [#106](https://github.com/monstercameron/GoWebFrameWerks/issues/106) peer resolution (`app.ResolvePeer`) | Gateway and request identity; Werks owns hook, Wire owns adapter | Werks `v1.14.2` | Public contract for trusted proxy resolution; spoofed direct-peer, trusted/untrusted chain, address/origin consistency and preflight tests. |
| [#107](https://github.com/monstercameron/GoWebFrameWerks/issues/107) binding/descriptor support | `rpc.Descriptor`, `Unary`, `NewBinding`, `Registry.Descriptor`, method bindings; Werks | Werks `v1.14.2` | Sealed typed descriptors and isolated binding snapshot; two registries from one shared contract retain independent handlers and metadata. |
| [#108](https://github.com/monstercameron/GoWebFrameWerks/issues/108) form and upload descriptors | Form/action registry and upload paths under `WithRegistry`; Werks | Werks `v1.14.2` | Public descriptors resolve to the same typed action as JSON; form/upload registrations and ownership tested. |
| [#109](https://github.com/monstercameron/GoWebFrameWerks/issues/109) admission timing / dispatch hook | `WithAdmission`, `Invoke`, form/upload and stream admission; Werks | Werks `v1.14.2` | Admission runs before body parse/spool and before stream headers; batch, SSR and local invocation share middleware; denial has no side effect. |
| [#110](https://github.com/monstercameron/GoWebFrameWerks/issues/110) build retirement signal | Tunnel/client build compatibility and reload response; Werks | Werks `v1.14.2` | Versioned capability negotiation and a real old-client/new-server fixture; preserve ordinary preconditions and never replay writes. |
| [#111](https://github.com/monstercameron/GoWebFrameWerks/issues/111) durable replay capability | `ReplayStore` integration; Werks owns hook, SQL provider/application own transaction | Werks `v1.14.2` | Atomic claim and result tied to application transaction; conflicting payload, winner crash and retry fixtures prove one logical commit. |
| [#112](https://github.com/monstercameron/GoWebFrameWerks/issues/112) fragment rendering | `RenderFragment` and optional HTML enhancement; Werks owns renderer, Wire owns adapter | Werks `v1.14.2` | Public context-aware renderer with escaped nodes and CSS collection; no boot/persistence leakage, ownership/disposal and no-JS form tests. |

Use the [Werks prerequisite inventory](v1.md#a-fix-werks-first) and
[v1 acceptance plan](v1.md) when recording fixture results. Never raise the
required Werks floor just to make an optional profile available. Keep optional
imports and modules out of the minimal HTTP/Werks profiles.

## Profiles and compatibility rules

| Profile | v1 status | Minimum capability |
| --- | --- | --- |
| Minimal HTTP | Required | `wire.Chain`, standard `net/http`, explicit host-owned handler composition. No Werks dependency is implied by `Chain`. |
| Werks in-process | Required | Public Werks RPC/app contracts for typed registration, request policy and lifecycle. Exact compatible Werks release remains to be demonstrated. |
| Two-instance | Required v1 acceptance profile | Shared durable state and replay semantics; provider-by-provider evidence. An in-memory implementation is not evidence of cross-instance behavior. |
| Native gRPC + browser tunnel | Required v1 acceptance profile | Shared method descriptors, real native gRPC and browser/proxy tests, including verified HTTP/2 Extended CONNECT on both hops. Availability is not yet established. |
| Gateway, MCP, token issuance, object storage, fragments/htmx/HTMLeX, ordinary sockets | Optional profiles | Separate modules or opt-in capabilities; core app must build and run without them. Each profile needs its own compatibility evidence and cannot be inferred from another profile. |

For every released module, state the exact toolchain and dependency tuple,
tested Werks/Widgets versions, profile, fixtures and results. The oldest
passing tuple is the tested floor; do not infer one from source links,
`go.mod`, an upstream issue, or a preview build. Keep Go requirements separate
for the root, CLI, providers and site.

- **Exported Go API:** compatible additions and new option fields are minor
  changes. Removing or retyping a symbol/field, changing a signature or
  behavior callers rely on, or adding a method to a public interface is
  breaking and requires a major release once stable v1 exists. Before v1,
  intentional breaking changes still require a migration note and coordinated
  update of examples and consumers.
- **Configuration:** additive optional settings may be minor. Changing a
  default, accepted value, validation rule, security meaning or required
  provider is compatibility-sensitive; a behavior that breaks valid existing
  configuration is major. Never silently replace durable storage with memory.
- **Errors and CLI:** preserve documented error categories, status mapping,
  exit codes and machine-readable fields. Additive codes/fields can be minor;
  changed meanings or removed values are major.
- **Wire/protocol formats:** additive negotiated capabilities may be minor
  only when old/new interoperability is proven. An incompatible unnegotiated
  encoding or required field is major. Retire a client format only after an
  explicit retirement signal, measured grace period and migration path; never
  infer safety from an HTTP 200 or replay a write after uncertain delivery.
- **Providers:** retain provider-neutral application types and run identical
  behavior fixtures against every claimed provider. Provider-specific schema,
  errors, locking and migration semantics must be documented. Replacing SQL
  engines is not automatically compatible: preserve isolation, constraints,
  transaction boundaries and replay guarantees, or publish a migration and
  treat the behavioral break as major.

## Change procedure and migration examples

For a proposed change, the API owner opens a compatibility entry with the
affected symbols, old/new behavior, owner, profile, upstream dependency and
evidence. The relevant area owner adds compile and runtime fixtures; provider
or transport claims need real implementations/peers. Review the `go.mod`
tuple with `GOWORK=off`, run the minimal consumer and relevant profile
fixtures, record the lowest passing release tuple, update [`api.md`](api.md),
examples and migration notes, then choose the SemVer level above. A missing
hook or failing evidence means **blocked**, not supported. Named approvers and
release sign-off remain to be assigned by the project; this document records
no approval.

**Adding a method to a public interface:** do not add it to an existing
provider interface in place; downstream implementations would stop compiling.
Introduce a narrow optional interface (for example, `type Drainer interface {
BeginDrain(context.Context) error }`) and detect/configure it explicitly, or
make the change in a major release. Test both the old implementation and the
new capability path. Do not claim drain support for providers lacking it.

**Retiring an old wire client:** publish a negotiated build/capability signal
and an explicit grace policy first. During the overlap, serve both formats if
the fixture proves both. Then warn/return the documented reload response for
the retired build. Remove the old format only in a major protocol change after
deployment evidence shows the grace period elapsed. Keep requests and writes
that have uncertain completion non-replayable. Without Werks #110 and real
old/new client evidence, retirement is blocked.

**Replacing a SQL provider:** keep the same application-owned `Post`, reader,
transaction and replay contracts. Add the new adapter and run the full storage
contract suite on both engines, including concurrent writes, rollback,
constraints, migration from existing data, replay after crash and two-instance
isolation. Document DDL and operational differences. A change that preserves
the contract is an implementation/provider choice; a changed isolation,
atomicity, error or migration guarantee requires an explicit migration and
may be a major compatibility break. Never silently move durable data or
substitute an in-memory provider.
