# Werks and Widgets upstream contract fixtures

**Status: pinned compile/runtime probes; integration acceptance remains
blocked where noted.** The executable consumer is the nested module
[`interop/contracts`](../interop/contracts). It uses published modules only:

| Module | Pinned release | Purpose |
| --- | --- | --- |
| `github.com/monstercameron/GoWebFrameWerks` | `v1.13.1` | Isolated Werks contract baseline. |
| `github.com/monstercameron/GoWebFrameWidgets` | `v0.14.0` | Current released Widgets public component surface. |
| Toolchain | `go1.28rc1 windows/arm64` | Toolchain recorded for the run below. |

The tags resolved in the available upstream repositories to Werks
`v1.13.1` commit `8a5bfee796f14a5c9ce5d478bf36e551a9411bdf` and Widgets
`v0.14.0` commit `712ca125e70449fb3ed740fb8e6e9048af3a66f9`. The documented
capability changes are recorded in Werks release commits `0571bc7` (`v1.11.0`),
`6572b23` (`v1.12.0`) and `cda24e3` (`v1.13.0`). Module checksums are pinned in
[`interop/contracts/go.sum`](../interop/contracts/go.sum).

There are no `replace` directives. Run from `interop/contracts` with
`GOWORK=off` and `GOTOOLCHAIN=go1.28rc1`:

```powershell
$env:GOWORK = 'off'
$env:GOTOOLCHAIN = 'go1.28rc1'
go mod verify
go vet ./...
go build ./...
go test -count=1 ./...
```

Observed results: module verification, vet and build passed; tests returned
`ok` on Windows/ARM64. Race testing is not claimed for this platform. This
suite verifies released API usability and selected
local behavior; it is not a two-instance, browser, database, real-gRPC or
ingress interoperability suite.

## Change since the original Werks v1.10.0 planning baseline

The planning inventory in [`v1.md`](v1.md#a-fix-werks-first) named v1.10.0 as
its source baseline. The selected v1.13.1 release includes these later
capabilities, evidenced by the tagged Werks release history:

- **v1.11.0:** gRPC tunnel method descriptors, routing, queue budgets and
  drain; in-process RPC calls; stream outcomes; readiness and SSR admission.
- **v1.12.0:** per-server RPC bindings; form and stream admission before
  parsing or response commitment; build retirement on open gRPC sockets;
  transactional replay; trusted peer resolution; fragment rendering.
- **v1.13.0:** stream resume without duplicates, generated typed RPC replay
  fixtures and a gRPC proxy delivery check; two queue-budget leaks were fixed.
- **v1.13.1:** exact patch release pinned by this fixture. No additional
  capability is claimed here based only on the version number.

Widgets `v0.14.0` publicly exposes `kit.Button` and its option types. The
fixture verifies one component can render via Werks `app.RenderFragment`; it
does not establish compatibility for the full Widgets catalogue, browser
hydration, or protected operator pages.

## Additional Wire integration evidence

The table below reports the isolated contracts module. The Wire root pins Werks
v1.16.0 for routed-proxy budget, admission and delivery hooks; native and
ingress modules still pin v1.14.2 to include the early gRPC reply fix from
v1.14.1. Werks' TLS/HTTP/2 Extended CONNECT server and proxy tests are in
[PR #148](https://github.com/monstercameron/GoWebFrameWerks/pull/148), separate
from the released root pin. Separate Go 1.28rc1 tests exercise more of the
application path.

- [Binding and form tests](../wire/form_native_test.go) reuse options after failed activation and build two independent servers concurrently. They exercise form and JSON submission, deny before multipart reads and check cleanup after a file spills to disk.
- [Dispatch tests](../wire/dispatch_native_test.go) count checks per batch entry, nested query and local invocation. SSR rejects direct and nested actions.
- [Stream tests](../wire/stream_native_test.go) check denial before headers, one quota debit, request cancellation and credential expiry. [Delivery tests](../delivery/delivery_native_test.go) reject a queued SSE frame after a revision change. Cross-instance revocation against shared durable state remains open.
- [Routed tunnel tests](../tunnel/lifecycle_native_test.go) exercise pre-dial denial, cancellation and drain. [Build retirement](../tunnel/rollout_native_test.go) checks reload trailers on an open socket. The [HTTP/2 browser fixture](../interop/ingress/) uses a separate unary bridge.
- [Native gRPC tests](../interop/native/protobuf_test.go) compare all four modes over HTTP/2 and the HTTP/1.1 WebSocket tunnel with generated protobuf bindings.

## Versioned fixture plan and outcome

“Tested floor” below means the lowest release actually exercised by this
fixture, not the release in which a capability first appeared. Only the
pinned versions above were exercised in this module, so the tested floor is
`Werks v1.13.1` and/or `Widgets v0.14.0` where the row applies. Source or
release history may show an earlier introduction, but that does not lower the
tested floor.

| Prerequisite / owner | Current released behavior and fixture evidence | Target behavior | Outcome / tested floor |
| --- | --- | --- | --- |
| Typed RPC and gRPC descriptors; Werks `rpc` / `grpcws`; #87, #107 | `rpc.Query` is typed; `grpcws.NewMethod` binds a full path, mode and typed codecs. `TestTypedBindingAndLocalDispatch` uses the query; `TestGRPCMethodAndDrainContracts` constructs a unary method. | One sealed declaration drives registration, authorization and native/browser transports; reject foreign registry, wrong codec, mode and type, with generated native client parity. | **Partial probe.** Released declaration APIs compile and local dispatch is exercised. Negative descriptor/foreign-registry matrix and generated native client are not exercised here. Floor: Werks `v1.13.1`. |
| Typed local dispatch and validation; Werks `rpc`; #88 | `rpc.Invoke` dispatches through middleware and handler; the fixture invokes one typed query. | Authorized SSR/MCP and other local callers share the normal policy path; reject mutation and raw-handler bypass. | **Partial probe.** Basic local query dispatch passes. Middleware equivalence, SSR restrictions and MCP integration remain unverified. Floor: Werks `v1.13.1`. |
| Independent per-server registry snapshots; Werks `rpc`; #87, #107 | `rpc.NewBinding`, staged `Handle` and `Activate` are public. `TestTypedBindingAndLocalDispatch` builds two bindings from one declaration and checks distinct results. | Concurrent creation, failed activation and retry, independent policy, no late registration/duplicate middleware, and protected cacheable-query rejection. | **Partial probe.** Two independent handler snapshots pass. Concurrency, failed retry and policy isolation are not established by this test. Floor: Werks `v1.13.1`. |
| Form and upload descriptors and admission; Werks `rpc`; #108–109 | `BindForm`, `UploadProc`, `HandleUpload` and `Registry.Descriptor` are public. `TestFormAndUploadDescriptors` checks form/upload metadata after binding. Werks v1.12 release history states admission is before form/upload parsing and stream commitment. | Expose stable descriptors; deny before parsing/spooling; same admission behavior across form, upload, JSON, batch, SSR and stream entry paths. | **Descriptor probe passes; ordering blocked.** No request-body instrumentation proves denied multipart input is never parsed or spooled. Floor for descriptor probe: Werks `v1.13.1`. |
| Stream admission, expiry, revocation and queued-data cancellation; Werks `rpc` / `grpcws` plus Wire identity; #109 | Public stream admission hooks and stream APIs exist in the selected release. Existing upstream release notes mention admission timing and stream resume fixes. This fixture has no connected stream or identity provider. | Reject before SSE headers, recheck resource/session on delivery, revoke from another instance, discard queued protected data, preserve unrelated calls on the socket. | **Blocked.** No real SSE or tunnel stream, shared revocation state, cross-instance test, or queue-discard evidence. Floor: undetermined for this full behavior. |
| gRPC completion status and trailers; Werks `grpcws`; #83 | Werks exposes status/trailer types and stream outcomes. This fixture only validates a typed method descriptor. | Distinguish truncated HTTP 200, explicit OK and trailers-only errors with an independent native gRPC peer. | **Blocked.** No transport peer or malformed/trailers-only response fixture. Floor: undetermined. |
| Routed proxy, pre-dial authorization and method allowlist; Werks `grpcws`; #89 | Released APIs include routed upstream proxy and admission hooks. No proxy is started by this fixture. | Deny OPEN before dial, route only allowlisted full method names and authorize the actual destination object. | **Blocked.** No dial counter, real upstream or object-policy test. Floor: undetermined. |
| Socket-wide queue bounds; Werks `grpcws`; #90 | Released API includes shared queue budgets and per-socket limits; v1.13.0 release notes record queue budget leak fixes. | Bound total bytes per socket and app, release credits on every exit, and measure stalled-reader memory. | **Blocked.** No concurrent stream load or measured memory/credit-release fixture. Floor: undetermined. |
| Build negotiation and retirement; Werks `rpc` / `grpcws`; #94, #110 | `grpcws.NewBuildPolicy` is exercised for one tolerated and one retired build in `TestPeerResolutionAndBuildRetirementHooks`. RPC client build update hooks are also present in v1.13.1. | Negotiate capabilities on old/new live clients; preserve ordinary preconditions and never replay a write after a retirement response. | **Policy probe passes; compatibility blocked.** No old-client/new-server or open-socket reconnect fixture. Floor for policy: Werks `v1.13.1`. |
| Drain and hijacked socket lifecycle; Werks `grpcws` / `app`; #91 | `grpcws.Drainer` is a public interface and `*grpcws.Server` satisfies it at compile time in `TestGRPCMethodAndDrainContracts`. | Withdraw readiness, stop admission, wait through grace, cancel and join active tunnel workers during rolling shutdown. | **Interface probe passes; lifecycle blocked.** No active socket, shutdown race or listener propagation test. Floor for interface: Werks `v1.13.1`. |
| Readiness and health checks; Werks `app`; #92 | v1.11 release history records readiness support. | Required stale checks and drain fail readiness; optional failures only degrade status. | **Blocked.** No required/optional check configuration or live endpoint assertion in this fixture. Floor: undetermined for the required behavior. |
| Trusted peer resolution; Werks `app`; #106 | `app.ResolvePeer` and `app.PeerFrom` are public. `TestPeerResolutionAndBuildRetirementHooks` proves an untrusted `X-Forwarded-For` does not replace the socket peer. | Resolve one external host/scheme/client consistently across logs, RPC, origin, CSRF and quota; test trusted chains, malformed/duplicate headers and spoofed direct peers. | **Partial probe.** One untrusted direct-peer case passes. Trusted-chain and cross-subsystem consistency remain unverified. Floor: Werks `v1.13.1`. |
| Durable shared replay; Werks `rpc` plus SQL provider/application transaction; #84, #111 | Werks exposes `ReplayStore`; the fixture commits and replays a result using `MemoryReplayStore`. | Atomically claim and store result with the business transaction across replicas; conflicting payload, crash recovery and retry produce one logical commit. | **Blocked for required guarantee.** In-memory replay is explicitly not durable or cross-instance evidence. No SQL provider is imported. Floor: undetermined for durable behavior. |
| Render admission; Werks `app`; #93, #109 | v1.11 release history records SSR admission. | Admit only eligible shell/deferred routes after guards; preserve redirects, denials and bounded overload behavior. | **Blocked.** No route guard, render queue, streamed response or overload fixture. Floor: undetermined. |
| Fragment rendering and Widgets component boundary; Werks `app` plus Widgets; #112 | `TestWidgetsButtonRendersThroughWerksFragmentAPI` renders `kit.Button` from Widgets `v0.14.0` through Werks `App.RenderFragment`, and checks visible content without boot payload. | Render selected rows without boot/persistence state, keep CSS and native form behavior, dispose islands once, and verify protected operator UI through authorized calls. | **Smoke probe passes; product boundary blocked.** No browser, CSS/island lifecycle, authorization, audit view or operator-denial fixture. Floor: Werks `v1.13.1`, Widgets `v0.14.0` for this smoke probe. |
| CLI generator and exact-version consumer checks; Werks `fw` / CI; #95–96 | These are separate CLI/release workspaces and are intentionally not imported by this portable contracts module. | Generate a clean consumer and run every pinned Werks tag with released Widgets/Wire companions. | **Blocked.** No generated app or CLI execution in this fixture. Floor: undetermined. |

The Wire consumers for the upstream gaps above are tracked in
[`compatibility.md`](compatibility.md#required-werks-hooks), with upstream
issues #106–112 and the inventory references #83–96. A released API or issue
closure alone does not unblock a row: the specified fixture evidence is still
required. This module does not copy Werks or Widgets implementation code and
does not raise the core Wire dependency floor.
