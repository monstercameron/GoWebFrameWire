# Native gRPC interoperability fixture

This nested module probes the native gRPC side of A03 using the application
types from `GoWebFrameWerks/examples/06-fullstack-rpc-ssr/shared`. The pinned
dependencies are GoWebFrameWerks v1.15.1, grpc-go v1.75.1 and protobuf v1.36.6.
The protobuf fixture uses grpc-go's generated interop test service.
The Go module declares Go 1.28rc1. The parent Wire module remains free of
third-party dependencies.

## Run

From this directory in PowerShell:

```powershell
$env:GOTOOLCHAIN = 'go1.28rc1'
$env:GOWORK = 'off'
go version
go mod verify
gofmt -l .
go vet ./...
go build ./...
go test -count=1 ./...
go test -race -count=1 ./...
```

The Go tests bind a real loopback TCP listener and use grpc-go's HTTP/2
transport with plaintext credentials (`h2c`). The JSON codec is advertised as
`application/grpc+json`. It exercises unary feed loading and bidirectional
feed events, including response delivery before client half-close, final
trailers, cancellation observed by the server, unknown methods, malformed
JSON and invalid application input.

The Node fixture checks browser `JSON.parse` of Go-encoded
`FeedResponse`/`LiveEvent` values and returns browser `JSON.stringify` request
bytes which Go decodes as `FeedRequest`/`LiveEventsRequest`. This proves the
two directions for the JSON codec shape against the shared Go types. Node is
only a browser-JavaScript codec fixture; it is not a real browser or an
end-to-end Wasm run. The focused test skips this portion if `node` is absent.

## Adapter decision and limits

This fixture selects grpc-go as the native HTTP/2 gRPC implementation and
JSON as the shared-type adapter for this probe. It avoids copied Go structs
and protobuf code generation while preserving the shared feed contracts.
Native clients must opt into the `json` content subtype. This is a valid
grpc-go codec path but it is not protobuf wire compatibility and will not
interoperate with a conventional generated protobuf client or server unless
that peer independently implements the same JSON subtype and service path.
If protobuf interoperability is required, the application needs an explicit
schema and generated or maintained protobuf adapter; shared Go source types
alone do not define protobuf field numbers.

## Protobuf transport

[The protobuf tests](protobuf_test.go) exercise the generated grpc-go test client
and typed Werks methods over a WebSocket proxy. Both use the same service
definition on real loopback HTTP/2 listeners. Tests cover unary, server streaming,
client streaming and bidirectional calls, including terminal reads. The proxy
uses HTTP/1.1 Upgrade on its client side. The generated messages stay in this
nested module. Application feed types continue to use the JSON fixture.

## Same-peer tunnel check

`TestGRPCWSTunnelSharesNativeFeedPeer` compares the same feed query and bidirectional events over native h2c and the Werks HTTP/1.1 WebSocket proxy. It verifies half-close, trailers and InvalidArgument. The proxy sends `application/grpc` without a subtype, so this isolated JSON-only test peer uses `grpc.ForceServerCodec(jsonCodec{})`. Mixed JSON and protobuf services need explicit codec negotiation.

The [browser fixture](../ingress/) sends a typed unary call over two HTTP/2 Extended CONNECT hops with a separate binary codec. Production authorization parity and browser protobuf interoperability remain open.

`TestPreviousBuildClientAgainstCurrentWerksServer` launches a separate client
module pinned to Werks v1.13.1 against the current v1.15.1 server. This records
compatibility for the v1 framing and a unary shared method; it does not claim
schema compatibility after an application changes its message types.
The native Werks server still accepts HTTP/1.1 Upgrade only. The separate
browser ingress probe proves two-hop Extended CONNECT using its own compatible
fixture; Werks #94 remains the blocker for that protocol on the native server.

## Queue pressure

[The pressure test](pressure_test.go) stalls one request stream while another
keeps sending on the same socket. The public Werks application budget exposes
inbound retained bytes and rejection counts. The test checks credit recovery
after reset, cancellation and disconnect. Per-socket counters and outbound
pressure require additional instrumentation.
