# RFC 8441 browser ingress probe

This standalone module tests a real browser WebSocket over HTTP/2 Extended
CONNECT to a Go TLS ingress, then tests the ingress-to-backend hop in two
modes. Certificates are generated in memory for loopback listeners only.

## Reproduce

From the Wire root, use Go 1.28rc1, Node, Playwright and Chromium. Set
the two paths to your local installations. The automated run builds Wasm
in a temporary directory, pins the test listener's public key for Chromium,
and verifies the Go hops using the loopback certificates.

```powershell
$env:GOTOOLCHAIN = "go1.28rc1"
$env:GOWORK = "off"
$env:PLAYWRIGHT_MODULE = (Resolve-Path ../HTMLeX/node_modules/playwright).Path
$env:CHROMIUM_PATH = Join-Path $env:LOCALAPPDATA "ms-playwright\chromium-1234\chrome-win64\chrome.exe"
$env:GODEBUG = "http2xconnect=1"
$env:WIRE_INGRESS_BROWSER = "1"
go -C interop/ingress test -count=1 -timeout=110s -v -run '^TestBrowser$' .
```

The test asserts both CONNECT hops, then calls the same live HTTP/2 peer
directly from Go using the [shared message and codec](shared/echo.go).
It also runs two text echo controls. Without the opt-in, ordinary module
tests still check that invalid terminal statuses cannot release unary data.

This serial unary adapter exists only in the fixture. Werks v1.14.2 accepts
HTTP/1.1 Upgrade on its native server. The fixture uses public Werks frames
and a custom binary codec to exercise HTTP/2. Production multiplexing,
authorization and generated protobuf calls through Chromium remain open.

## Manual diagnostics

Build the browser-side typed client from `interop/ingress`. It imports Werks
v1.14.2 and uses its public `grpcws.Dial`, `NewMethod` and `UnaryMethod` APIs.
The Wasm output stays outside the repository:

```powershell
$env:GOWORK = "off"
$env:GOTOOLCHAIN = "go1.28rc1"
$env:GOOS = "js"
$env:GOARCH = "wasm"
$env:WASM_PATH = Join-Path $env:TEMP "wire-ingress-browser-probe.wasm"
go build -o $env:WASM_PATH ./browserwasm
Remove-Item Env:GOOS, Env:GOARCH
```

In PowerShell, start the HTTP/2 backend and ingress in one terminal:

```powershell
# From the Wire repository root
Set-Location interop/ingress
$env:GOWORK = "off"
$env:GOTOOLCHAIN = "go1.28rc1"
$env:GODEBUG = "http2xconnect=1"
go run . h2
```

Copy the printed `INGRESS_URL`. In a second terminal, run the browser driver:

```powershell
# From the Wire repository root, using a sibling HTMLeX checkout
$env:PLAYWRIGHT_MODULE = (Resolve-Path ../HTMLeX/node_modules/playwright).Path
Set-Location interop/ingress
$env:CHROMIUM_PATH = Join-Path $env:LOCALAPPDATA "ms-playwright\chromium-1234\chrome-win64\chrome.exe"
node .\browser_probe.cjs https://127.0.0.1:PORT/ws
```

With `WASM_PATH` unset, the browser driver launches headless Chromium with
`--enable-features=WebSocketOverHttp2`, ignores TLS errors only in its isolated
Playwright context, offers the `probe.v1` subprotocol, receives the backend
greeting, sends `browser-ping`, and requires the same text back. Exit code zero
means the WebSocket opened and the echo arrived. This keeps the original echo
probe available.

For the typed call, keep the printed `INGRESS_URL` and run the browser driver
with the Wasm artifact from the previous step:

```powershell
$env:WASM_PATH = Join-Path $env:TEMP "wire-ingress-browser-probe.wasm"
node .\browser_probe.cjs https://127.0.0.1:PORT/ws
```

The Wasm client negotiates `grpc-ws.v1`, sends a typed
`/probe.v1.Echo/Unary` request, and checks the typed response. The backend
decodes the public Werks tunnel frames and forwards the gRPC request to a
separate loopback TLS HTTP/2 service. That service returns actual HTTP/2
`grpc-status` and `Probe-Result` trailers. The backend requires status `0` and
`Probe-Result: typed-unary-ok` before sending the response and terminal trailer
frame to the browser. The Wasm unary client also rejects non-OK tunnel status.

Stop the first process with Ctrl+C, then repeat the first command using
`go run . h1`. Run the same browser command against its new printed ingress
URL. This control deliberately translates the ingress Extended CONNECT into
an HTTP/1.1 WebSocket Upgrade at the backend.

## Observed run

Toolchain and runtime versions:

- Go `go1.28rc1 windows/arm64`
- Node.js `v26.13.0`
- Playwright npm package `1.59.1` from sibling HTMLeX
- Playwright Chromium revision directory `chromium-1234`, executable product
  version `151.0.7922.34`
- Windows `windows/arm64`
- Go client Extended CONNECT required `GODEBUG=http2xconnect=1` on this
  Go 1.28rc1 build. The Go TLS servers set
  `http.Server.HTTP2.EnableConnectProtocol = true`.

With `go run . h2`, Chromium reported an open WebSocket and received
`backend-accepted` followed by the echo `browser-ping`. The observed server
records were:

```text
INGRESS method="CONNECT" proto="websocket" http_version="HTTP/2.0"
BACKEND method="CONNECT" proto="websocket" http_version="HTTP/2.0"
INGRESS upstream_method="CONNECT" upstream_proto="websocket" upstream_http_version="HTTP/2.0" upstream_status=200
BACKEND websocket_frame opcode=1 bytes=12
BACKEND websocket_frame opcode=8 bytes=16
```

With `go run . h1`, the same browser flow succeeded, but the second hop
explicitly downgraded to a normal WebSocket Upgrade:

```text
INGRESS method="CONNECT" proto="websocket" http_version="HTTP/2.0"
BACKEND method="GET" proto="" http_version="HTTP/1.1" upgrade="websocket"
DOWNGRADE ingress_http_version="HTTP/2.0" ingress_method="CONNECT" backend_http_version="HTTP/1.1" backend_method="GET" backend_upgrade="websocket" backend_status=101
BACKEND websocket_frame opcode=1 bytes=12
BACKEND websocket_frame opcode=8 bytes=16
```

The `h1` control is not evidence of two-hop RFC 8441. Use `h2` for that claim;
keep `h1` as separately identified fallback evidence. Both modes forwarded a
text frame and the browser close frame. The `h1` control does not run the typed
call.

The typed run uses the same Chromium and Playwright versions above. Chromium
reported `grpc-ws.v1` open, sent OPEN, DATA and HALF_CLOSE for stream 1, then
received typed DATA and a terminal trailer frame. The backend logged
`GRPC_UPSTREAM method="/probe.v1.Echo/Unary" http_version="HTTP/2.0"
http_status=200 grpc_status=0 probe_result="typed-unary-ok"` and
`BACKEND grpcws_trailers stream=1 grpc_status=0
probe_result=["typed-unary-ok"]`. Browser result was
`{"outcome":"ok","response":"typed-browser-response"}`.

## Module checks

From this directory:

```powershell
$env:GOTOOLCHAIN = "go1.28rc1"
$env:GOWORK = "off"
go test -count=1 ./...
go vet ./...
$env:GOOS = "js"
$env:GOARCH = "wasm"
go build -o (Join-Path $env:TEMP "wire-ingress-browser-probe.wasm") ./browserwasm
Remove-Item Env:GOOS, Env:GOARCH
$probeBuild = Join-Path $env:TEMP "wire-ingress-probe.exe"
go build -o $probeBuild .
Remove-Item -LiteralPath $probeBuild
```

`go test -race -count=1 ./...` is unavailable on this host because Go reports
that the race detector is unsupported on `windows/arm64`.
