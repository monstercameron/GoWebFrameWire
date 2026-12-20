# Issue #82: MCP Apps preview evaluation

**Decision: stop before adding presence or embedded-preview APIs; allow a read-only application prototype after the v1 release gate.** No compatible MCP Apps host was available for this evaluation. Issue #67 remains open, and the v1 plan keeps this experiment outside the release result.

## Evidence from the current repository

- `docs/agent-workflows.md` proposes a read-only Widgets preview in a compatible MCP Apps host, measuring Wasm startup, CSP and sandbox behavior, with a text fallback and approval bound to the trusted app origin.
- Existing Wire and Widgets examples show protected application operations and local rendering, but do not implement an MCP Apps resource or prove host sandbox behavior.
- The current machine has no identified compatible MCP Apps host connected to this checkout. Consequently no host render, startup time, cancellation, CSP, disconnect or text-fallback result was observed.

## Acceptance-item assessment

| Acceptance item | Finding |
| --- | --- |
| Measure rendering, cancellation, CSP and text fallback; clear local presence on disconnect | Not measured. A host and its supported sandbox/runtime are prerequisites. Presence cleanup is also not implemented as a host integration here. |
| Ensure preview/presence cannot authorize changes and deny cross-tenant access | The documented design keeps previews read-only and approvals on the app origin. No host integration was tested, so these are design constraints rather than verified guarantees. |
| Record compatibility cost and go/stop decision | Decision recorded here. Proceed only with a read-only, app-owned host prototype; do not add write authority or a Wire API. |

## Compatibility and cost

Host-specific resource registration, iframe/sandbox policy, CSP, origin handling, lifecycle callbacks and Wasm/runtime support all add compatibility work. Presence requires a separate expiring authenticated stream and disconnect cleanup; it cannot be inferred from a preview being visible. The host must never supply authority for app writes. Cross-tenant checks and every mutation remain enforced by the trusted app service.

## Next experiment

Select and pin one MCP Apps host/runtime. Render a minimal read-only Widgets view and text fallback. Measure cold and warm startup separately; record browser, host and Wasm versions. Exercise CSP and sandbox restrictions, cancellation while loading, host close/disconnect and presence expiry. Attempt cross-tenant reads and ensure they are denied. Submit a forged presence update and a preview-originated write request; verify neither reaches an authorized mutation path. Keep approval on the app origin and verify it is independently required.

**Conclusion:** go only for a read-only application prototype after a compatible host is available; stop for Wire APIs and write authority now. Host-specific acceptance items remain open.
