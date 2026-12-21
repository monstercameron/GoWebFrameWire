# Wire transport plan

**Draft for discussion · 20 December 2026**

Design only. The baseline is Werks v1.10.0. See the [required Werks changes](docs/v1.md#a-fix-werks-first) before relying on proposed hooks.

## One contract for browser and server

An application owns a portable Go package containing its request, response and event types. Wasm, native clients and Go handlers import it directly. Keep database models, secrets and server-only dependencies outside that package. Widgets can consume the same values when rendering.

Werks already demonstrates this in [the shared feed contract](https://github.com/monstercameron/GoWebFrameWerks/blob/v1.10.0/examples/06-fullstack-rpc-ssr/shared/rpc.go). For example, the browser subscribes with `shared.LiveEventsRequest` and renders `shared.LiveEvent` values. The server produces those exact types. A field rename should break stale consumers at compile time.

For the tunnel, define the full method name, streaming mode and typed request and response codecs once beside those types. Reuse them on both sides. Werks currently takes these arguments separately in [client calls](https://github.com/monstercameron/GoWebFrameWerks/blob/v1.10.0/rpc/grpcws/client_api.go) and [server registrations](https://github.com/monstercameron/GoWebFrameWerks/blob/v1.10.0/rpc/grpcws/server_native.go). The proposed Werks descriptor is shared by both clients, service registration, routing and authorization. See the [v1.0 acceptance plan](docs/v1.md).

Shared Go types still need an encoding when they cross a network. Use the existing [typed codecs](https://github.com/monstercameron/GoWebFrameWerks/blob/v1.10.0/rpc/grpcws/wire_codec.go) for Go peers. A conventional protobuf service needs matching protobuf bytes, field numbers and method paths. Choose a compatible codec for those methods and share the same message types. A generic Wire proxy should forward payloads without importing each app or decoding its records. Only an embedded handler or explicit translation adapter needs the app package.

Keep a previous-client fixture. An already downloaded Wasm binary may use yesterday's types after the server updates.

Wire's native fixture pins a previous client to Werks v1.13.1 and runs it
against a Werks v1.15.1 server. Compile-negative modules ensure typed methods
reject mismatched request and response types at build time. These fixtures
cover the recorded v1 protocol and method contract; they do not guarantee
compatibility after an application changes its message schema.
The native Werks server still lacks RFC 8441 Extended CONNECT (Werks #94).
Wire's separate browser ingress fixture proves both HTTP/2 hops through its
own framing adapter, but it does not close that native-server integration gap.

## Routes and responsibilities

| Path or client | Proposed behavior | Scope |
| --- | --- | --- |
| Browser at `/_fw/grpc-ws` | Prefer HTTP/2 Extended CONNECT and negotiate `grpc-ws.v1` over secure WebSockets. Carry many independent calls on one connection. | First priority |
| Native gRPC | Ingress routes HTTP/2 `application/grpc` directly to the same service as the bridge. Preserve trailers and cancellation. | v1 |
| HTTP/1.1 and HTTP/2 | Serve or proxy normal requests, SSR, Wasm, typed HTTP RPC, SSE and uploads. Use TLS with ALPN in production. | Hosting baseline |
| Agent at `/mcp` | Use [Streamable HTTP in the app](docs/mcp-ssr.md#production-mcp) for opted-in queries and confirmed actions. Validate mirrored headers against the request and enforce delegated access in the app. | Required for the v1 demo |
| Ordinary WebSockets | Use `socket.Handler` on a separate authenticated route with its own allowed subprotocol and limits. HTTP/1.1 Upgrade and RFC 8441 Extended CONNECT are supported by the optional module. Enable Extended CONNECT on each hosting HTTP/2 server or proxy hop. Preserve the negotiated subprotocol. | Optional profile |
| Browser without WebSockets | Use Werks HTTP RPC for unary calls and SSE for server streams where explicitly bound. | v1 fallback. gRPC-Web later. |
| HTTP/3 | The public ingress can terminate QUIC for pages and assets. Keep HTTP/2 and HTTP/1.1 available. | Later |
| WebRTC | Exchange authenticated offers, answers and ICE candidates over the tunnel. Test STUN and short-lived TURN credentials separately. | Later |

## Reference deployment

| Caller | Route | Enforcement |
| --- | --- | --- |
| Browser | Browser → ingress → app bridge over HTTP/2 Extended CONNECT, then one HTTP/2 gRPC request per OPEN to the service | Verify socket identity and method access before dialing. Strip client identity assertions. Use authenticated backend credentials with short-lived audience-bound delegation. |
| Native | Native client → ingress → service over HTTP/2 gRPC, bypassing the app bridge | Authenticate the native credential at the service. Preserve full method and deadline. |
| HTTP RPC, SSR, MCP | Ingress → app → registered procedure | Use typed local dispatch when co-located. Otherwise call the same authenticated service. |

The service validates the method, issuer, audience, delegation and tenant on each path. Apply caller quota there once. Authorize resources in the typed handler. Never forward raw browser cookies or MCP bearer tokens to the backend.

**Ingress contract.** The ingress owns public TLS. Use TLS with ALPN `h2` and verified peer identities on private HTTP/2 hops. Permit cleartext HTTP/2 only on isolated development links. Require `SETTINGS_ENABLE_CONNECT_PROTOCOL` and `CONNECT` with `:protocol=websocket` independently on the edge and upstream WebSocket hops. Require native HTTP/2 gRPC to the service with trailers, concurrent reads and writes, half-close and reset propagation. Disable buffering on streaming routes.

**Proof.** Pin real browser and ingress builds. Capture protocol, method and protocol field at ingress and app. Verify a response arrives before client half-close. Repeat with the proxy backend restricted to HTTP/1.1. Record any fallback separately and fail the HTTP/2 gate on downgrade. Compare decisions and trailers for a native call and two multiplexed calls, including one denial with no upstream dial. The optional host gateway adds a hop that must pass the same tests.

**Forwarding.** Install the proposed Werks `app.ResolvePeer` once outside every handler, including Wire, logs, rate limits and plain HTTP routes. The edge replaces caller forwarding fields from its socket peer and validated public host. Each hop verifies its immediate peer against explicit trusted prefixes and transport identity. Walk addresses right to left to the first untrusted peer. Ignore forwarding data on direct requests and reject ambiguous trusted chains. Rebuild outgoing headers. Werks needs one request-scoped client address, host and scheme for RPC, logs, rate limiting and origin checks. Retain the raw peer separately. Forwarding fields never authenticate a principal.

## Tunnel format and negotiation

**Draft for Werks.** This describes [the current binary layout](https://github.com/monstercameron/GoWebFrameWerks/blob/v1.10.0/rpc/grpcws/wire_frames.go) and proposes stricter negotiation and lifecycle rules. Validate against captured old clients before treating the specification as final.

Prefer RFC 8441 HTTP/2 Extended CONNECT with the websocket protocol on Go 1.28. The standalone Wire `socket.Handler` accepts it when its host enables `HTTP2Config.EnableConnectProtocol`; it also accepts HTTP/1.1 Upgrade. Configure and verify the setting on each hosting or proxy hop. Do not silently downgrade an authentication, policy or subprotocol refusal. The `gateway` module still does not proxy Extended CONNECT; verify the actual transport independently on each hop.

Clients offer supported WebSocket subprotocols in order of preference. Select a single mutually supported version and echo it before accepting calls. Start with `grpc-ws.v1`. Keep v1 available while older clients are supported. Reject no overlap. Werks v1.10.0 allows an omitted offer. Inventory such clients before enforcing the proposed strict handshake. HTTP negotiation, tunnel framing and application schema compatibility are separate concerns.

One binary WebSocket message contains one frame. The 10-byte header is a big-endian uint32 stream ID, one byte for type, one byte for flags and a big-endian uint32 payload length. Require exact length and enforce limits before allocation. Send zero flags for v1. All lengths below count bytes and all multibyte integers use network byte order.

| Type | Payload and transition |
| --- | --- |
| 1 OPEN | Client chooses a nonzero unused stream ID. Send a uint16-length-prefixed full method path, an int64 relative deadline in milliseconds and metadata. Zero means no caller deadline. Enforce server limits independently. |
| 2 DATA | One gRPC length-prefixed message with a one-byte compression flag, uint32 size and payload. Check the method's streaming mode and bound decoded size. |
| 3 HALF_CLOSE | Empty. Ends client sends while leaving responses open. |
| 4 TRAILERS | Terminal uint32 gRPC code, uint16-length-prefixed message and trailing metadata. A valid trailers-only error is final. End-of-file without status cannot mean success. |
| 5 RESET | A uint32 cancellation code terminates the affected stream and releases its budget. Other streams continue. |
| 6 PING and 7 PONG | Echo bounded keepalive payloads. These tunnel messages are separate from WebSocket control frames. |

[Metadata](https://github.com/monstercameron/GoWebFrameWerks/blob/v1.10.0/rpc/grpcws/wire_util.go) starts with a uint16 key count. Each key is a uint16-length-prefixed lowercase name, a uint16 value count and that many uint16-length-prefixed values. Reject oversized fields before encoding. Do not depend on key ordering or treat caller-supplied identity fields as verified.

Reject malformed framing as a connection error. Reject unknown methods, duplicate opens or invalid call transitions without dispatching another request. Test late frames after cancellation, truncated DATA, stale credentials and missing trailers with current and previous client fixtures.

## Who can see each call

1. **Opaque gateway.** The gateway limits connections and routes hosts. The Werks app terminates the socket, runs per-method interceptors and checks typed resources. Reject procedure policy in gateway configuration.
2. **Terminating bridge.** The app mounts the Werks [upstream bridge](https://github.com/monstercameron/GoWebFrameWerks/blob/v1.10.0/rpc/grpcws/proxy_native.go). Werks must add a pre-dispatch interceptor and resolve allowlisted methods to configured HTTP/2 services. Its current single target and missing interceptor path are prerequisites. The service checks decoded object access for both native and tunneled traffic.

### What HTTP can carry

Native gRPC already uses HTTP/2 for unary, server-streaming, client-streaming and bidirectional calls. Browser Fetch does not expose the same full-duplex and trailer semantics. The Werks tunnel supplies stream IDs, messages, half-close, cancellation and terminal status over one WebSocket. It is a Werks subprotocol, distinct from gRPC-Web.

When WebSockets are unavailable, expose only explicitly supported HTTP equivalents. Report unavailable client-streaming and bidirectional methods clearly. Never replay a partially sent mutation over a fallback transport. Reconnect and resume subscriptions only with an application-defined cursor or acknowledgement.

The [Werks v1.10.0 WebSocket handshake](https://github.com/monstercameron/GoWebFrameWerks/blob/v1.10.0/rpc/grpcws/ws_native.go) uses HTTP/1.1 hijacking. Retain it as a compatibility fallback. WebSockets over HTTP/2 and HTTP/3 require separate Extended CONNECT implementations and tests. The [Werks HTTP/3 interface](https://github.com/monstercameron/GoWebFrameWerks/blob/v1.10.0/app/http_transport_native.go) requires a concrete QUIC listener. Do not infer gRPC or WebSocket support over HTTP/3 from an HTTP/3 page load.

**Socket identity.** Bind the handshake to the verified session and its revision. Check freshness at OPEN and before protected delivery. On logout, user switch, session rotation, credential expiry or session-wide revocation, close all calls on that socket, clear its local data and require a fresh authenticated handshake. Never silently retarget an existing subscription to another user. A method or object denial alone terminates only the affected call.

## Retired builds

Keep the [HTTP 426 contract](https://github.com/monstercameron/GoWebFrameWerks/blob/v1.10.0/app/rolling_deploy_native.go#L115-L137). Werks v1.15.1 sends `fw-build` metadata on each build-aware Wasm OPEN, including reused sockets, and on build-aware native calls. Use it only for compatibility. Accept current and tolerated builds. Give legacy peers missing this field an explicit compatibility window.

[The routed retirement test](tunnel/rollout_native_test.go) exercises a write before and after expiry on the same socket. The authenticated service checks the window before running the method. The second call reaches the service and receives reload trailers. Further calls fail locally. Existing long-lived subscriptions still need a separate retirement check.

Before dispatch, reject retired builds with `FailedPrecondition` and trailers `fw-reload-required: 1` and `fw-build: <current>`. Preserve both through the bridge, including trailers-only responses. End affected subscriptions at retirement with the same signal. The Werks client stops reconnects and prompts once per target build. A native caller surfaces a typed update error. Generic precondition failures never trigger reload. Never replay a write. Keep previous assets available through the grace period. Test older clients that lack this behavior for safe failure.

## Trace propagation

Validate W3C `traceparent`, bound and filter `tracestate`, drop untrusted baggage and start a fresh trace on invalid input. HTTP, SSR loaders, MCP and local RPC inherit the Go context. Give each OPEN its own trace context. Extract allowlisted trace metadata, start a bridge span and inject the child context into upstream gRPC metadata. Verify two calls sharing a socket have independent parents.

End spans on status, cancellation or drain. Link outbox and job attempts to the originating span. Export latency, time to first byte, active calls, queued bytes, quota rejections and terminal codes with bounded app, method, transport and outcome labels. Exclude payloads, caller IDs and trace IDs from labels.

The Wire routed bridge also writes per-OPEN admission and terminal records. Each carries the outer request ID and a random connection ID, so concurrent calls on one upgraded request can be correlated without logging caller metadata or payloads. `Bridge.RevokeSession(grantID, revision)` closes all sockets for that credential revision after authoritative session revocation commits.

## Compression

Choose one HTTP encoder per route, either the app or the ingress. The gateway passes encoded bodies through unchanged. Keep compression out of shared Go types and procedure signatures.

- **Static assets.** Let `fw build` precompress Wasm, JS and CSS. Reuse Werks’ [variant negotiation](https://github.com/monstercameron/GoWebFrameWerks/blob/v1.10.1/app/server_negotiate_native.go) for available gzip, Brotli, optional Zstandard and identity files. Honor quality weights and exclusions. Preserve the original media type, merge `Vary: Accept-Encoding` and use lengths and validators for the selected bytes. Verify HEAD, conditional requests and ranges against that variant.
- **Buffered responses.** Opt eligible routes into [`app.NewGzipMiddleware`](https://github.com/monstercameron/GoWebFrameWerks/blob/v1.10.1/app/traffic_gzip_native.go) using Go’s `compress/gzip`. Start with the Werks 512-byte threshold. Skip ranges, pre-encoded bodies, `no-transform` and pages mixing secrets with reflected input. Keep page and fragment cache keys distinct.
- **Progressive delivery.** Default streamed SSR, HTMLeX fragments and SSE to identity. If compression is enabled, flush each complete application unit through the encoder and ingress. Bound buffering, propagate cancellation and measure time to first visible update.
- **Request bodies.** Allow compressed input only on selected routes. Bound encoded bytes before [Werks payload handling](https://github.com/monstercameron/GoWebFrameWerks/blob/v1.10.1/app/http_transport_native.go) and decoded bytes before binding. Reject unsupported encodings with 415 and either size limit breach with 413.
- **gRPC and WebSockets.** Exclude upgrades, Extended CONNECT and gRPC from HTTP body compression. Leave WebSocket compression off for the tunnel. Verify `grpc-encoding`, `grpc-accept-encoding`, each DATA message’s compression flag and decoded limits with a native peer. [Werks’ Wasm gzip writer](https://github.com/monstercameron/GoWebFrameWerks/blob/v1.10.1/rpc/grpcws/gzip_wasm.go) emits stored blocks, so budget for the full outgoing payload plus framing.

## Production checks

- **Status correctness.** With Go 1.28rc1 and Werks v1.16.0, `GOWORK=off go test -count=1 ./tunnel -run '^TestRoutedTunnelValidatesUpstreamResponses$'` exercises Wire's routed bridge against a real TLS HTTP/2 backend. It covers compressed and uncompressed calls, a truncated message body, missing and duplicate status, invalid content type, trailers-only failure and an over-limit response. HTTP transport compression is disabled so it cannot compress the gRPC tunnel a second time.
- **Capacity.** Werks v1.16.0 exposes `WithProxyServerOptions` for routed proxies. Wire's `tunnel.Config` now carries stream, socket and application queue limits into that hook. `TestRoutedTunnelQueueBudgetsKeepFastCallsMoving` runs separate socket-cap and app-cap cases against a real TLS HTTP/2 backend: each rejects the stalled call while an unrelated fast call on the same connection succeeds. The test sends up to 8 MiB to exceed transport flow-control buffering; both scenarios observed 49,162 B retained under a 64 KiB limiting budget. Cancellation, RESET and disconnect cancel their upstream work; drain returns the shared budget to zero. Werks v1.16.0's `TestQueueBudgetSharedAcrossSockets` covers sharing one app budget across proxy connections. Queue limits cover retained inbound payload bytes, not total process memory.
- **Wasm compression size.** On Go 1.27.3 `windows/arm64` and Node v26.13.0, the Werks `rpc/grpcws` package was built with `GOOS=js GOARCH=wasm` and executed using Go's `wasm_exec_node.js`. `EncodeLPM(data, true)` produced these complete outgoing LPM lengths (including the 5-byte LPM envelope): 0 → 28 B, 1 → 29 B, 1 KiB → 1,052 B, 65,535 B → 65,563 B, 65,536 B → 65,569 B, and 1 MiB → 1,048,684 B. Stored DEFLATE adds 23 B per block plus the 5-byte LPM envelope; each additional 65,535-byte block adds 5 B. These are encoded payload sizes, not measured heap or process memory.
- **Identity.** Require an allowed browser Origin and the expected subprotocol. Authenticate the connection and authorize each method. The bridge creates fresh upstream requests from stream metadata. An authenticated upgrade does not automatically authenticate each upstream call. Establish trusted identity at the service or through an explicit bridge hook. Do not trust client-supplied identity headers.
- **Lifecycle.** Propagate deadlines, reset and disconnect. Track upgraded connections separately because Go HTTP shutdown does not drain hijacked sockets. Withdraw readiness, allow ingress propagation, stop accepting new streams, allow a bounded drain, then cancel remaining work.

## First proof

1. Put a feed subscription and a bidirectional echo method in one shared Go contract. Use protobuf-compatible encoding for the independent gRPC backend. Keep any interoperability test dependencies isolated from the Werks core.
2. Invoke the same backend from a browser through Wire and from a native gRPC client over HTTP/2. Compare decoded values, metadata, trailers and terminal status. Verify all four call modes, including responses arriving before the client finishes sending.
3. Open two subscriptions on one socket. Cancel one and verify the backend observes cancellation while the other keeps receiving events. Repeat with a deadline, a stalled client and a backend restart.
4. Block WebSocket upgrades and verify an explicitly bound read still works over HTTP. Confirm an in-flight write is never silently retried. Run the previous-client fixture against the current server.

The [Chromium fixture](interop/ingress/) verifies a shared Go unary call over two TLS Extended CONNECT hops and a direct HTTP/2 call to the same service. The [native fixture](interop/native/) tests generated protobuf in all four modes over HTTP/2 and an HTTP/1.1 Upgrade tunnel. Browser multiplexing, protobuf over Extended CONNECT and production per-call authorization still require separate proof.

### Protocol references

[gRPC over HTTP/2](https://github.com/grpc/grpc/blob/master/doc/PROTOCOL-HTTP2.md) · [gRPC-Web](https://github.com/grpc/grpc/blob/master/doc/PROTOCOL-WEB.md) · [WebSockets over HTTP/2](https://www.rfc-editor.org/rfc/rfc8441) · [WebSockets over HTTP/3](https://www.rfc-editor.org/rfc/rfc9220) · [WebRTC connectivity](https://webrtc.org/getting-started/peer-connections)
