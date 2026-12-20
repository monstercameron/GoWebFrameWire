# Wire transport plan

**Draft for discussion · 20 December 2026**

This is a proposal for Wire based on GoWebFrameWerks 1.9.0. Wire has no implementation yet.

## One contract for browser and server

An application owns a portable Go package containing its request, response and event types. Wasm, native clients and Go handlers import it directly. Keep database models, secrets and server-only dependencies outside that package. Widgets can consume the same values when rendering.

Werks already demonstrates this in [the shared feed contract](https://github.com/monstercameron/GoWebFrameWerks/blob/v1.9.0/examples/06-fullstack-rpc-ssr/shared/rpc.go). For example, the browser subscribes with `shared.LiveEventsRequest` and renders `shared.LiveEvent` values. The server produces those exact types. A field rename should break stale consumers at compile time.

For the tunnel, define the full method name, streaming mode and typed request and response codecs once beside those types. Reuse them on both sides. Werks currently takes these arguments separately in [client calls](https://github.com/monstercameron/GoWebFrameWerks/blob/v1.9.0/rpc/grpcws/client_api.go) and [server registrations](https://github.com/monstercameron/GoWebFrameWerks/blob/v1.9.0/rpc/grpcws/server_native.go). A shared method descriptor would be a small addition to evaluate in the demo.

Shared Go types still need an encoding when they cross a network. Use the existing [typed codecs](https://github.com/monstercameron/GoWebFrameWerks/blob/v1.9.0/rpc/grpcws/wire_codec.go) for Go peers. A conventional protobuf service needs matching protobuf bytes, field numbers and method paths. Choose a compatible codec for those methods and share the same message types. A generic Wire proxy should forward payloads without importing each app or decoding its records. Only an embedded handler or explicit translation adapter needs the app package.

Keep a previous-client fixture. An already downloaded Wasm binary may use yesterday's types after the server updates.

## Routes and responsibilities

| Path or client | Proposed behavior | Scope |
| --- | --- | --- |
| Browser at `/_fw/grpc-ws` | Negotiate `grpc-ws.v1` over secure WebSockets. Carry many independent calls on one connection. | First priority |
| Native gRPC client | Accept HTTP/2 with `application/grpc`. Route by host and full service method to an HTTP/2 backend. Preserve trailers and cancellation. | First priority |
| HTTP/1.1 and HTTP/2 | Serve or proxy normal requests, SSR, Wasm, typed HTTP RPC, SSE and uploads. Use TLS with ALPN in production. | Hosting baseline |
| Ordinary WebSockets | Proxy HTTP/1.1 Upgrade on separate configured routes. Preserve the negotiated subprotocol. | Hosting baseline |
| Browser without WebSockets | Use Werks HTTP RPC for unary calls and SSE for server streams where explicitly bound. Consider gRPC-Web for external browser clients. | Compatibility |
| HTTP/3 | Add a QUIC listener on UDP alongside TCP. Advertise only while reachable. Keep HTTP/2 and HTTP/1.1 available. | Optional adapter |
| WebRTC | Send authenticated offers, answers and ICE candidates over the existing tunnel. Peers exchange media or data directly where possible. Provide STUN and short-lived TURN credentials for connectivity. | Signaling first |

Use one public hostname and port where practical. TCP 443 serves HTTPS and WSS. UDP 443 can serve QUIC. WebRTC media has its own ICE-negotiated network paths. Operating a TURN relay or a group media server is a separate capacity and deployment decision.

## Two ways to run the tunnel

1. **Application handles the call.** Wire forwards the upgraded socket to a Werks app that registered typed handlers with `grpcws.NewServer`. The app owns per-method authorization, stream limits and codecs. Wire can enforce connection limits but cannot count individual calls inside an opaque socket.
2. **Wire handles the tunnel.** Mount [`grpcws.NewUpstreamProxy`](https://github.com/monstercameron/GoWebFrameWerks/blob/v1.9.0/rpc/grpcws/proxy_native.go) against a configured HTTP/2 service. Each WebSocket stream becomes one HTTP/2 POST. A native gRPC client can call that same service through Wire directly. Use a fixed backend per tunnel route initially. The current bridge accepts one base URL.

Choose the mode explicitly per route. Prefer the second for the interoperability demo. It lets both clients call one service implementation. Generic forwarding does not automatically expose a Werks handler as a native HTTP/2 gRPC service.

### What HTTP can carry

Native gRPC already uses HTTP/2 for unary, server-streaming, client-streaming and bidirectional calls. Browser Fetch does not expose the same full-duplex and trailer semantics. The Werks tunnel supplies stream IDs, messages, half-close, cancellation and terminal status over one WebSocket. It is a Werks subprotocol, distinct from gRPC-Web.

When WebSockets are unavailable, expose only explicitly supported HTTP equivalents. Report unavailable client-streaming and bidirectional methods clearly. Never replay a partially sent mutation over a fallback transport. Reconnect and resume subscriptions only with an application-defined cursor or acknowledgement.

The [current WebSocket handshake](https://github.com/monstercameron/GoWebFrameWerks/blob/v1.9.0/rpc/grpcws/ws_native.go) uses HTTP/1.1 hijacking. Keep that path available even when the page loads over HTTP/2 or HTTP/3. WebSockets over HTTP/2 and HTTP/3 require separate Extended CONNECT implementations and tests. The [Werks HTTP/3 interface](https://github.com/monstercameron/GoWebFrameWerks/blob/v1.9.0/app/http_transport_native.go) requires a concrete QUIC listener. Do not infer gRPC or WebSocket support over HTTP/3 from an HTTP/3 page load.

## Production checks

- **Status correctness.** The current bridge's `extractUpstreamTrailers` defaults to success for HTTP 200 without `grpc-status`. Treat missing status as an error, preserve valid trailers-only failures and reject unexpected content types. Test initial metadata and compression explicitly before promising transparent forwarding.
- **Capacity.** [Werks defaults](https://github.com/monstercameron/GoWebFrameWerks/blob/v1.9.0/rpc/grpcws/wire.go) allow 128 streams per connection and 4 MiB of queued input per stream. That permits up to 512 MiB of queued payload per fully loaded socket before overhead. This is a theoretical allowance, not preallocated memory. Bound total bytes per socket and per app, enforce per-identity limits and test a slow reader alongside a fast one. Multiplexed calls still share one TCP connection.
- **Identity.** Require an allowed browser Origin and the expected subprotocol. Authenticate the connection and authorize each method. The bridge creates fresh upstream requests from stream metadata. An authenticated upgrade does not automatically authenticate each upstream call. Establish trusted identity at the service or through an explicit bridge hook. Do not trust client-supplied identity headers.
- **Lifecycle.** Propagate deadlines, reset and disconnect. Track upgraded connections separately because Go HTTP shutdown does not drain hijacked sockets. Stop accepting new streams, allow a bounded drain, then cancel remaining work.

## First proof

1. Put a feed subscription and a bidirectional echo method in one shared Go contract. Use protobuf-compatible encoding for the independent gRPC backend. Keep any interoperability test dependencies isolated from the Werks core.
2. Invoke the same backend from a browser through Wire and from a native gRPC client over HTTP/2. Compare decoded values, metadata, trailers and terminal status. Verify all four call modes, including responses arriving before the client finishes sending.
3. Open two subscriptions on one socket. Cancel one and verify the backend observes cancellation while the other keeps receiving events. Repeat with a deadline, a stalled client and a backend restart.
4. Block WebSocket upgrades and verify an explicitly bound read still works over HTTP. Confirm an in-flight write is never silently retried. Run the previous-client fixture against the current server.

The Werks [native package tests](https://github.com/monstercameron/GoWebFrameWerks/blob/v1.9.0/rpc/grpcws/grpcws_test.go) passed during this review, including a hand-written HTTP/2 test backend. The Wasm package also built. Real browser and independent gRPC interoperability through Wire remain to be demonstrated.

### Protocol references

[gRPC over HTTP/2](https://github.com/grpc/grpc/blob/master/doc/PROTOCOL-HTTP2.md) · [gRPC-Web](https://github.com/grpc/grpc/blob/master/doc/PROTOCOL-WEB.md) · [WebSockets over HTTP/2](https://www.rfc-editor.org/rfc/rfc8441) · [WebSockets over HTTP/3](https://www.rfc-editor.org/rfc/rfc9220) · [WebRTC connectivity](https://webrtc.org/getting-started/peer-connections)
