# Deferred developer and operator pilots

**Decision date:** 2026-12-20

**Scope:** Wire issues [#79](https://github.com/monstercameron/GoWebFrameWire/issues/79), [#80](https://github.com/monstercameron/GoWebFrameWire/issues/80), [#81](https://github.com/monstercameron/GoWebFrameWire/issues/81) and [#84](https://github.com/monstercameron/GoWebFrameWire/issues/84).
**Decision:** Stop before adding a Wire API. Keep all four experiments outside the v1 release gate.

These are H-track research items in the delivery plan. The checks below establish the current Wire boundary and existing executable evidence; they do not claim that a recorded development session, generated CLI workflow, browser action explorer or operations MCP pilot has run end to end.

## #79 — Recorded failures to regression tests

**Decision (2026-12-21): Go, owned by Werks. Hold #79 open until two Werks changes land.** Wire adds no API or dependency.

Checked on Go 1.28rc1 linux/arm64 with synthetic data only:

| Criterion | Result |
| --- | --- |
| A recorded late update generates a test that fails on the faulty version and passes after the fix | **Not in Werks v1.19.0.** Its `fw_replay_to_test` emits every `rpc_response` as an immediate mock, so the recorded late order is lost. **Proven on Werks PR [#152](https://github.com/monstercameron/GoWebFrameWerks/pull/152)**, merged locally onto v1.19.0 (`c1c04f7`): `TestRecordedLateSuggestionFailsThenPassesAfterFix` and the rest of the `mcpserver` package pass. The PR is open. |
| Missing evidence is flagged and never passes | **Partly.** Without an `appFactory` the generated test calls `t.Skip`. With an `appFactory` and no recorded outcome, the header says `INCOMPLETE SCAFFOLD` but the test still runs and passes. `newEnv` in `tools_testgen.go` checks only for a missing factory. PR #152 does not change this. |
| Development tools stay out of production | **Pass.** `go list -deps ./examples/draftreview` lists no `replay`, `testkit`, `cmd/fw` or `mcp` package. |

The PR #152 fixture is a synthetic Werks app with the same late-result invariant. It is not a generated test of Wire's `examples/draftreview`, which has no Werks app factory with test IDs to bind. That package keeps its hand-written suite for late, stale, cancelled and superseded suggestions.

**To close:** merge Werks #152, skip a generated test that has no recorded outcome, release Werks, then repeat this check on the released version.

**Compatibility cost:** the generator, app factory and typed mocks belong to Werks `fw` and `testkit`. A Wire adapter would couple Wire to a development-only recorder format.

## #80 — Reviewable scaffolds and type-aware fixes

**Decision: Stop pending a narrow Werks prototype with revision-safe edits.** `docs/agent-workflows.md` assigns generation and mechanical repairs to Werks `fw`. Existing upstream replay-test generation is evidence that consumer-module generation is possible, but it does not establish generation of forms, tables, RPC calls, disabled tool proposals and tests, nor lease-scoped edits, repeatable regeneration, non-overlap merging or rejection of a stale source revision.

No source generator or suggested-patch API exists in this Wire checkout, and no acceptance test here exercises those cases. The current Go tests do not establish this issue's generator behavior. The prototype should live with the Werks declarations and CLI, use Go AST/type information, and demonstrate all three file-revision cases before any Wire-facing integration is considered.

**Compatibility cost:** generated output becomes app-owned Go source and must remain optional, stable across repeated runs, compilable for native and Wasm consumers, and safe around hand edits. A Wire generator would create a second source of truth and extend a public API before those costs are measured.

## #81 — Bounded accessible-action exploration

**Decision: Stop until a resettable browser fixture and portable action schema exist.** The existing Wire suite checks draft state transitions and policy fixtures, including `examples/draftreview` and `wiretest`. `go test -count=1 ./examples/draftreview ./wiretest` passed. These tests do not discover accessible controls, emit a causal replay fixture, apply explicit exploration budgets, or test manifest staleness and private form-field redaction.

The design places accessible control metadata and replay in Werks/browser test infrastructure. No browser action manifest or state-exploration harness is present in this checkout, so a mock-only Wire test would not measure the requested browser behavior. The next experiment should use a resettable app with a fixed seed and a small reviewed invariant set, then save and replay its minimized failing sequence.

**Compatibility cost:** a manifest can become a de facto test protocol and can expose sensitive form data. Keep it development-only, non-authoritative, versioned with the app build, and limited by depth, time and action count. Do not add a Wire endpoint until a portable fixture format and redaction rules have executable coverage.

## #84 — Read-only operations MCP and incident fixtures

**Decision: Stop before a separate operations MCP pilot.** Wire already has a protected operator status/stream monitor and tenant-filtered bounded activity ring. Its operator tests exercise access, scope, revision changes, revocation, capacity and disconnects. The optional MCP module has a distinct resource URL and audience, scoped tool registry, safe error projection and bounded stateless requests. `go test -count=1 ./...` passed in `mcp`, and `go test -count=1 ./operator` passed in the root module.

The security models do not yet compose into the requested pilot: `operator.New` accepts a non-delegated operator principal, while `mcp.New` only creates a session server for delegated principals. Existing MCP tests cover delegated app tools, not an operator audience. `wiretest` supplies synthetic identities, scoped in-memory records and caches, but no adapter turns a bounded redacted trace lookup into a synthetic scenario with explicit assumptions. Therefore the requested scoped inspection plus incident reconstruction has not been demonstrated.

**Compatibility cost:** the pilot needs a separate endpoint, audience, registry and network boundary, plus bounded redacted trace lookup and a synthetic-fixture projection. Reusing app MCP or weakening its delegated-only check would merge trust domains. Any follow-up must prove operator-only discovery and calls, untrusted log handling, bounded lookups, explicit fixture assumptions and absence of writes, drain or rollback.

## Evidence run

On Go `go1.28rc1 windows/arm64`, the following commands passed on 2026-12-20:

| Command | Result |
| --- | --- |
| `go test -count=1 ./examples/draftreview ./wiretest ./operator` (Wire root) | All three packages passed. |
| `go test -count=1 ./...` (`mcp` module) | MCP module passed. |

These focused checks support the cited existing behavior only. They are not acceptance proof for the unrun end-to-end experiments above. No public API, generated artifact or release version was changed.
