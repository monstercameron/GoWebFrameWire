# Deferred developer and operator pilots

**Decision date:** 2026-12-20

**Scope:** Wire issues [#79](https://github.com/monstercameron/GoWebFrameWire/issues/79), [#80](https://github.com/monstercameron/GoWebFrameWire/issues/80), [#81](https://github.com/monstercameron/GoWebFrameWire/issues/81) and [#84](https://github.com/monstercameron/GoWebFrameWire/issues/84).
**Decision:** Stop before adding a Wire API. Keep all four experiments outside the v1 release gate.

These are H-track research items in the delivery plan. The checks below establish the current Wire boundary and existing executable evidence; they do not claim that a recorded development session, generated CLI workflow, browser action explorer or operations MCP pilot has run end to end.

## #79 — Recorded failures to regression tests

**Decision: Go for a Werks-owned follow-up; no Wire integration in this change.** Werks issue [#85](https://github.com/monstercameron/GoWebFrameWerks/issues/85) is closed. Its maintainer reports that v1.11.0 added app binding, executable outcome assertions and incomplete-scaffold reporting, and v1.13.0 added typed query/task mocks and consumer-module DOM-hash pass/fail coverage. Typed action mocks remain unsupported and are reported as such. This removes the original missing-app-binding blocker.

Wire has an adjacent deterministic late-result regression suite: `examples/draftreview` tests late and stale suggestion rejection, newer human edits, cancellation and superseded runs. `go test -count=1 ./examples/draftreview` passed. Werks PR [#152](https://github.com/monstercameron/GoWebFrameWerks/pull/152) adds a project-scoped replay fixture for a late suggestion, deferred typed query resolution in `fw_replay_to_test`, and a generated consumer test. Its test first fails when the stale assistant result overwrites a newer human edit, then passes when a revision guard is enabled. The fixture contains no production credentials or private form values and is copied into a temporary project before generation. Local `GOWORK=off go vet ./...` and `GOWORK=off go test -count=1 ./...` passed in Werks `cmd/fw`; Werks CI has not yet reported checks for the rebased PR head. This is a synthetic Werks app fixture for the same late-result invariant, not a generated test of Wire's `examples/draftreview` package. The experiment remains owned by Werks `fw`/`testkit`; Wire adds no API or dependency. The go decision stands, with integration evidence pending PR #152 CI and review.

**Compatibility cost:** no Wire dependency or public API is justified. The generator, app factory and typed mocks belong to Werks `fw`/`testkit`; a Wire adapter would couple Wire to development-only recorder formats and would not supply the missing causal evidence.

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
