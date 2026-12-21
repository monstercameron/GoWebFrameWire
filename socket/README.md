# Ordinary application WebSockets

`socket.Handler` mounts an authenticated application WebSocket on its own
route. The handler negotiates only configured application subprotocols, checks
the request origin and verified principal, disables compression, and enforces
message and connection limits. Application framing stays in the supplied
callback; the profile does not share the `/_fw/grpc-ws` tunnel.

HTTP/1.1 Upgrade works on a regular `net/http` server. RFC 8441 Extended
CONNECT works over HTTP/2 when the host opts in:

```go
server := &http.Server{
	Addr:      ":8443",
	Handler:   mux,
	HTTP2:     &http.HTTP2Config{EnableConnectProtocol: true},
}
```

Set `EnableConnectProtocol` on every HTTP/2 server or proxy hop that carries
the socket. The handler does not provide an ingress proxy. A host that cannot
negotiate Extended CONNECT may use HTTP/1.1 Upgrade; authentication, origin or
subprotocol refusals are returned as errors and never trigger a downgrade.

`SessionValid` is checked at handshake and every `SessionInterval` while the
connection is open. A false result closes the socket and cancels its handler.
Choose an interval that fits the application's revocation bound and make the
lookup honor cancellation. The authenticated request itself must carry a
verified, unexpired principal; the callbacks do not replace authentication.

Run `GOWORK=off go test -count=1 ./...` from this module. The HTTP/2 test uses
a real TLS HTTP/2 peer and RFC 8441 framing; the Upgrade tests use real local
WebSocket connections. See `socket_test.go` for protocol refusal, limits,
session revocation and coexistence with the independent RPC tunnel.
