# Issue #78: gRPC-Web compatibility evaluation

**Decision: stop before adding a Wire adapter; keep the explicit HTTP RPC and SSE fallback as the documented browser fallback.** This repository review did not run a gRPC-Web client against a server. Issue #67 remains open, and the v1 plan keeps gRPC-Web outside the release result.

## Evidence from the current repository

- `PROTOCOLS.md` states that browser Fetch does not expose native gRPC's full-duplex and trailer semantics. It limits current fallback calls to explicitly exposed HTTP equivalents and says never to replay a partially sent mutation.
- `interop/native` exercises native gRPC modes and the Werks WebSocket tunnel with real loopback peers, but explicitly says its tunnel client path uses HTTP/1.1 Upgrade. It is not gRPC-Web evidence.
- `interop/ingress` proves a typed unary call over two HTTP/2 Extended CONNECT hops. It is a separate Werks WebSocket protocol, not gRPC-Web.
- No gRPC-Web client harness or adapter is present in the checkout. Node and Docker are unavailable on this machine, so a real browser gRPC-Web client/server interoperability run was not available here.

## Acceptance-item assessment

| Acceptance item | Finding |
| --- | --- |
| Show interoperating modes, headers, errors and trailers against a real client | Not measured. Existing native and WebSocket fixtures use different protocols and cannot establish gRPC-Web behavior. |
| Refuse unsupported duplex behavior and prove a partially sent mutation is never replayed on downgrade | The protocol policy is documented, but there is no gRPC-Web downgrade path or test proving this adapter behavior. |
| Record compatibility cost and go/stop decision | Decision recorded here. Do not add an adapter until a concrete external browser requirement justifies a maintained implementation and full real-client coverage. |

## Compatibility and cost

An adapter would need to define the supported unary and server-streaming profile, binary/text framing, metadata restrictions, status and trailer translation, CORS behavior, message limits and cancellation. Browser client-streaming and bidirectional calls cannot be treated as equivalent to native gRPC. Any downgrade after bytes of a mutation may have an uncertain outcome; retry ownership must remain with the initiating caller and replay safety must be explicit. A dependency would add a distinct compatibility and update surface.

## Next experiment

When the external browser requirement and harness are available, run a pinned, maintained gRPC-Web client against a real adapter and native gRPC service. Capture unary and server-streaming metadata, initial headers, trailers-only errors, in-band terminal errors, malformed frames, cancellation and size limits. Confirm client-streaming and bidirectional modes fail before sending. Inject a disconnect after mutation bytes have been sent and assert the client reports an uncertain result and does not issue a second request. Record exact client, adapter and server versions.

**Conclusion:** stop for Wire API and dependency adoption now; retain the existing explicit fallbacks. Interoperability and partial-mutation acceptance items remain open.
