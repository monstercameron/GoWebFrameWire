# Agent workflows for GoWebFrame

**Implementation status · Go 1.28.** The [typed draft stream](../draft/) and [headless editor example](../examples/draftreview/) cover the local suggestion, review and undo flow. The Widgets review panel, reconnectable Werks stream and developer replay integration are still planned.

Start with two outcomes. A user can review a proposed change in the real app and undo it safely. A developer can reproduce a reported failure before changing the app. Use the same feed for both.

## What to prioritize

| Priority | Ideas | First deliverable | Owner |
| --- | --- | --- | --- |
| First user workflow | 8, 12, 13, 7 | Stream a suggested post into a review panel, apply selected changes to a typed draft, undo locally and publish once with approval | App, Wire, Werks, Widgets |
| First developer workflow | 1, 3 | Turn an out-of-order assistant result into a failing test and explain the visible change | Werks `fw` and `testkit` |
| Next developer improvements | 2, 4, 6, 5 | Generate reviewed scaffolds, attach safe fixes, explore short action sequences and coordinate edits | Werks CLI |
| Optional app integrations | 9, 10, 11, 14 | Presence, semantic controls, embedded review UI and permission-aware search | Application adapters |
| Operator pilots | 15, 16 | Read-only incident inspection and synthetic regression fixtures | Separate operator service and `wiretest` |

Keep the browser and native gRPC proof first. Fit the first user workflow into the [feed rehearsal](v1.md#release-rehearsal) with a deterministic provider. Keep live model access optional. The other experiments can ship independently.

## A user reviews an assistant draft

A user asks the assistant to shorten a post. While the answer streams, the user edits the last sentence. The assistant must preserve that edit, even if an older run finishes late. This is the first regression case and the reason to keep the suggestion separate from the form.

### Delegate only the requested work

- The app owns model choice, prompts and orchestration. Wire supplies identity, limits, approval checks and audit through existing procedure policy. Keep a small provider interface at the consumer. Use a deterministic fake in tests and isolate any model SDK on the server.
- Derive a short-lived delegation from the verified session, with a server-assigned assistant identity. Intersect current user access, tenant, client grant, allowed procedures and purpose on every call. A read-only summarizer cannot publish. Never give a model session cookies, bearer tokens, arbitrary HTTP access or a privileged service account.
- Bind the same typed procedures and reviewed projections as [production MCP](mcp-ssr.md#production-mcp). Use local dispatch for the in-app assistant. Each entry point opts in separately. Neither inherits the other's tool list. Treat retrieved posts, attachments and model text as untrusted input. Limit data sent to providers independently of what the human may read.
- Bound time, bytes, tool calls, model spend and concurrent runs per user and tenant. Stop on cancellation, revocation or budget exhaustion. Record user, assistant, procedure, outcome and usage in the protected audit view. Keep prompts, drafts and credentials out of telemetry.

### Stream a suggestion

1. Start a run with a scoped operation ID, the draft revision and approved input fields. Use a typed [Werks stream](https://github.com/monstercameron/GoWebFrameWerks/blob/v1.9.0/rpc/rpc.go#L786-L818). Include run ID and sequence on every event. Distinguish text deltas, a complete validated candidate, failure and cancellation. Partial text is never executable input.
2. Use the existing [bounded SSE writer](https://github.com/monstercameron/GoWebFrameWerks/blob/v1.9.0/rpc/server_native.go#L779-L820). Bound bytes as well as message count, batch small deltas and propagate send errors upstream. Tie the cancel function to `rx.OnCleanup`, Stop and disconnect. Cancel the provider request and ignore late or duplicate events. Require a terminal event before offering Apply.
3. A reconnect can resume a retained run from its cursor when supported. Otherwise report interruption. Never restart paid inference or a mutation just because a stream reopened. Test browser and native reconnection separately.
4. Reuse [Widgets Conversation](https://github.com/monstercameron/GoWebFrameWidgets/blob/74ab7a53abc4d3dd943f23466e1f6bed351be105/widgets/conversation.go) for keyed messages, streaming state, Stop and retry. Default to escaped text. Optional Markdown needs a maintained parser, restricted links and sanitized rendering. No raw model HTML. The inspected Widgets checkout has this component and [typed bindings](https://github.com/monstercameron/GoWebFrameWidgets/blob/74ab7a53abc4d3dd943f23466e1f6bed351be105/widgets/typed_form.go) beyond the reference site's v0.14.0 pin. Verify the chosen release before scaffolding.

### Make undo honest

| State | User control | Guarantee |
| --- | --- | --- |
| Streaming or proposed | Stop or reject | Discard the candidate. No domain write or queued publish. Already consumed inference may still cost money. |
| Applied to a local draft | Undo or redo | Group the selected field changes into one labelled `rx.CommandHistory` entry. Restore only that change. Preserve unrelated edits. |
| Published and explicitly reversible | Revert | Invoke a separate authorized, idempotent compensating action against the expected revision. A conflict leaves the newer value intact. |
| Irreversible or externally delivered | Confirm before acting | Explain the effect before approval. Never advertise undo for sent messages, external notifications or consumed resources. |

Generate a candidate of the app's editable Go type. Disallow unknown and protected fields. Show a field-level diff with the original, current and proposed values in the real `validate.TypedForm`. Auto-merge only untouched fields selected by the user. Require a decision for overlapping edits. Validate again after merging and on the server. Keep [optimistic state](https://github.com/monstercameron/GoWebFrameWerks/blob/v1.9.0/rx/optimistic.go) separate from committed data.

[CommandHistory](https://github.com/monstercameron/GoWebFrameWerks/blob/v1.9.0/rx/command_history.go#L5-L42) is local to an owner and uses callbacks without an error return. Keep Ctrl+Z local. On publish, retire the draft entry and show the committed revision. A durable revert uses its own operation ID, permission check and audit record linked to the original. Never erase the original audit trail. For the feed, demonstrate durable revert on an editable saved draft. Publishing cannot recall copies already seen.

Applying a suggestion grants no publishing permission. Do not send a local draft to an external MCP client unless the user explicitly shares the selected content. Never transfer the in-app grant or approval to that client. For an agent-requested post, bind the [trusted approval](mcp-ssr.md#confirm-a-post-across-instances) to the final reviewed content. Any later change invalidates that approval. Reauthorize at commit and preserve the existing one-post, one-event, one-job guarantee.

## A developer reproduces the failure

**Existing leverage.** Werks v1.9.0 already has [recording and export](https://github.com/monstercameron/GoWebFrameWerks/blob/v1.9.0/cmd/fw/internal/mcpserver/tools_recording.go), `fw_replay_inspect` and `fw_replay_to_test`. The [replay generator](https://github.com/monstercameron/GoWebFrameWerks/blob/v1.9.0/cmd/fw/internal/mcpserver/tools_replay.go#L203-L264) emits comments for signal writes, RPC responses, expected errors and DOM hashes. A formatted test can therefore miss the original bug.

1. **Record inputs.** In an opt-in development session, capture accessible actions, route, build, locale, seed, clock increments and the ordered completion of mocked dependencies. Redact before recording. Exclude credentials and private form values. Capture derived signal writes as evidence. Forcing those values during replay could hide the faulty handler.
2. **Replay causes.** Bind the real app with `testkit.WithApp`. Reuse [fake time and RPC mocks](https://github.com/monstercameron/GoWebFrameWerks/blob/v1.9.0/testkit/mocks.go). Add scripted stream fixtures for cancellation, failure and late delivery. Use `testing/synctest` for isolated Go concurrency. Require a browser fixture for behavior the headless environment cannot reproduce. Report missing inputs explicitly.
3. **Check the intended result.** Start run A, edit the form, start B, finish B and deliver a late chunk from A. Assert the human edit survives, B is the only selectable candidate and no publish occurred. Minimize the steps, show the same assertion failing on the affected revision, then passing after the fix. A recorded bad DOM hash alone cannot define correct behavior.
4. **Explain the change.** Extend [`fw_why`](https://github.com/monstercameron/GoWebFrameWerks/blob/v1.9.0/cmd/fw/internal/mcpserver/tools_agent_observe.go#L60) with bounded development-only cause IDs linking an event or RPC completion to a write, memo, binding and DOM update. Preserve multiple parents for batches. Mark missing or evicted links as unknown. Recency alone cannot establish causation.

### Make the developer loop faster

| Idea | Proposed extension | Acceptance check |
| --- | --- | --- |
| 2. Contract generation | Extend `fw` alongside `gen-routes`. Read Go declarations with standard Go AST and type information. Generate opt-in handler stubs, typed form fields, table columns, disabled tool registration examples and test fixtures. Keep app-owned Go types and existing RPC calls directly usable without generation. Require explicit field, label, validation and exposure choices. | Preview a diff, run twice with no churn, compile native and Wasm consumers, preserve hand edits and prove a new private field never appears automatically. |
| 4. Mechanical repairs | Extend [`SuggestedPatch`](https://github.com/monstercameron/GoWebFrameWerks/blob/v1.9.0/cmd/fw/internal/diag/diag.go#L16-L37), `fw fix` and `fw update` with source revision and receiver-type checks. Keep ambiguous errors advisory. | Reject stale matches. Apply an unambiguous edit once, format and rerun the failing check. |
| 6. State exploration | Use accessible actions in a resettable fixture with bounded depth, time, seed and a reviewed set of invariants. Save the shortest failure found as a replay. | Exercise cancellation, stale responses, denied writes and duplicate submissions. Report coverage and unexplored branches. Bounded exploration gives no proof of completeness. |
| 5. Scoped leases | Extend the [single writer lease](https://github.com/monstercameron/GoWebFrameWerks/blob/v1.9.0/cmd/fw/internal/mcpserver/lease.go) only after mapping routes and procedures to affected files, including generated outputs. Acquire the whole set atomically. Keep a project-wide fallback. | Disjoint edits proceed. Overlaps block. Expired writers fail a generation and revision check even after another agent acquires the scope. External editors can still change files. |

## Optional experiments

- **9. Presence.** Use an authenticated server stream for agent presence and proposed edits. Expire cursors quickly and keep presence separate from durable mutations. [`OpenTypedChannel`](https://github.com/monstercameron/GoWebFrameWerks/blob/v1.9.0/web/realtime/typed.go#L127) uses BroadcastChannel for local contexts. It cannot provide cross-device delivery or authorization.
- **10. Semantic actions.** Start with accessible names and a development-only manifest linking stable control IDs to procedures and form fields. Keep [`h.Action`](https://github.com/monstercameron/GoWebFrameWerks/blob/v1.9.0/h/attrs.go#L166) for the HTML form action URL. A production manifest needs explicit exposure and filtering. A discovered control grants no authority.
- **11. Embedded review.** Try a small read-only Widgets preview using [MCP Apps](https://modelcontextprotocol.io/extensions/apps/overview) in a compatible host. Measure Wasm startup, CSP and sandbox compatibility. Provide a text fallback. Keep binding approval on the trusted app origin.
- **14. Semantic search.** Use an optional retrieval index alongside authoritative SQL. Update from versioned outbox jobs. Enforce tenant and access filters before retrieval, recheck every result against current records before disclosing text, and drop stale or deleted records. Verify revocation during an indexing delay.

## Operators

**15. Start read-only.** Give operator MCP a separate audience, registry, endpoint and network boundary. Allow scoped health, status and bounded redacted trace or log lookups. Treat log contents as untrusted data. Keep drain and rollback out of the pilot. Later, delegate them to the deployment controller with explicit permissions, exact target and version, fresh approval, audit and recovery checks.

**16. Reconstruct a scenario.** A request ID locates evidence. Normal traces omit bodies, secrets and database state. Use route, build, status, timing and dependency outcomes to suggest a synthetic `wiretest` fixture with fake identities. List every assumption. Never replay production credentials or writes. Promote it to a regression only when it fails for the reported reason.
