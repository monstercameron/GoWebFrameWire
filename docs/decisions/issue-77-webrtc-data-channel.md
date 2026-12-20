# Issue #77: WebRTC data-channel evaluation

**Decision: stop before adding a Wire API; allow a separately owned prototype after the v1 release gate.** This is a design and feasibility evaluation, not a completed peer interoperability test. Issue #67 remains open, and the v1 plan explicitly keeps WebRTC outside the release result.

## Evidence from the current repository

- `ideas.md` recommends exchanging offers, answers and ICE candidates over an established authenticated tunnel, using STUN for discovery and short-lived TURN credentials only when direct connectivity fails. It says relay operation should be decided separately.
- `PROTOCOLS.md` assigns per-method authorization to the application/service and distinguishes the WebSocket tunnel from WebRTC. Its existing interoperability fixtures establish tunnel behavior, not WebRTC behavior.
- The current module does not define a WebRTC signaling API, a `PlayerPosition` application type, a TURN provider, or a real two-peer fixture. The current machine has no configured TURN service. Therefore there is no observed WebRTC latency, cancellation, delivery, credential-expiry, or relay-cost result to report.

## Acceptance-item assessment

| Acceptance item | Finding |
| --- | --- |
| Compare a shared `PlayerPosition` over peer and WebSocket paths, including latency, cancellation and delivery semantics | Not measured. The repository has no shared `PlayerPosition` fixture or WebRTC peer. A meaningful result requires the same versioned payload and network conditions on both paths. |
| Deny cross-room signals, revoke access and test expired TURN credentials | The design places signal and resource authorization at the application and recommends short-lived TURN credentials. These cases have not been exercised against peers or a TURN service. |
| Record compatibility cost and go/stop decision | Decision recorded here. Do not add a Wire API or operate TURN as a core requirement. |

## Compatibility and cost

The application would need a portable signaling contract, authenticated offer/answer/ICE exchange, room-level authorization, revocation behavior, ICE configuration, credential issuance and browser-specific connectivity diagnostics. A data channel also changes ordering and reliability choices and does not inherit the tunnel's RPC status or per-call cancellation semantics. TURN adds a separately operated bandwidth and abuse boundary. Those costs belong to an application-owned prototype first.

## Next experiment

After #67 is resolved, use two real browser peers and a controlled signaling service. Send identical versioned position samples over WebRTC and the existing WebSocket path; record one-way or round-trip latency with the clock method stated, delivery/drop behavior, cancellation and teardown. Add direct, STUN-assisted and TURN-relayed cases. Test cross-room denial, session revocation during signaling and expiry of TURN credentials. Record TURN bytes and duration. Do not infer production support from a loopback-only test.

**Conclusion:** go only for an isolated application prototype when a real peer and relay environment is available; stop for Wire API or core relay support now. Empirical acceptance items remain open.
