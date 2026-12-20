# RFC 8441 browser ingress probe

This standalone module tests a real browser WebSocket over HTTP/2 Extended
CONNECT to a Go TLS ingress, then tests the ingress-to-backend hop in two
modes. Certificates are generated in memory for loopback listeners only.

## Reproduce

Use Go 1.28rc1, Node.js, the Playwright package available in the sibling
`HTMLeX` checkout, and the Playwright Chromium 1234 executable. No npm install,
certificate import, or machine trust change is required.

In PowerShell, start the HTTP/2 backend and ingress in one terminal:

```powershell
# From the Wire repository root
Set-Location interop/ingress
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

The browser driver launches headless Chromium with
`--enable-features=WebSocketOverHttp2`, ignores TLS errors only in its isolated
Playwright context, offers the `probe.v1` subprotocol, receives the backend
greeting, sends `browser-ping`, and requires the same text back. Exit code zero
means the WebSocket opened and the echo arrived.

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
text frame and the browser close frame. This fixture does not test gRPC,
trailers, application half-close semantics, concurrent streams, or production
certificate validation.

## Module checks

From this directory:

```powershell
$env:GOTOOLCHAIN = "go1.28rc1"
go test -count=1 ./...
go vet ./...
$probeBuild = Join-Path $env:TEMP "wire-ingress-probe.exe"
go build -o $probeBuild .
Remove-Item -LiteralPath $probeBuild
```

`go test -race -count=1 ./...` is unavailable on this host because Go reports
that the race detector is unsupported on `windows/arm64`.
