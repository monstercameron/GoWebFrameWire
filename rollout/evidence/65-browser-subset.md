# Issue 65 browser transport subset

This records a real Chromium and Wasm run of the existing ingress probe. It is
transport evidence only; it is not the requested rolling feed rehearsal.

## Tested tuple

- Wire checkout: `f7fdae15f8f065f849a7beb12affbd55d3595fd8` plus the working-tree
  documentation and socket regression tests.
- Go: `go1.28rc1 windows/arm64`.
- Werks dependency in `interop/ingress`: `v1.14.2`.
- Node: `v26.13.0`; Playwright: `1.66.1`.
- Chromium: `151.0.7922.34`.
- Browser profile: `interop/ingress/browser_test.go`'s ephemeral TLS certificates
  and temporary browser context.

## Reproduction

From the Wire root, install Playwright in a temporary directory and run:

```powershell
$env:GOWORK = "off"
$env:GOTOOLCHAIN = "go1.28rc1"
$env:PLAYWRIGHT_MODULE = Join-Path $env:TEMP "wire-65-75-playwright/node_modules/playwright"
$env:CHROMIUM_PATH = Join-Path $env:LOCALAPPDATA "ms-playwright/chromium-1234/chrome-win64/chrome.exe"
$env:GODEBUG = "http2xconnect=1"
$env:WIRE_INGRESS_BROWSER = "1"
go -C interop/ingress test -count=1 -timeout=110s -v -run '^TestBrowser$' .
```

## Observed trace

- `typed`: Chromium connected with WSS. The ingress and backend each logged
  HTTP/2 `CONNECT`, `proto="websocket"`, status 200. The gRPC fixture logged
  `/probe.v1.Echo/Unary`, HTTP/2, `grpc_status=0`; the browser result was
  `{"outcome":"ok","response":"typed-browser-response"}`.
- `echo`: the browser's ordinary WebSocket text control also used Extended
  CONNECT on both hops and received `backend-accepted` then `browser-ping`.
- `fallback`: the frontend used HTTP/2 Extended CONNECT and the ingress
  explicitly downgraded the backend hop to HTTP/1.1 GET Upgrade; the browser
  received the same text echo. This is recorded as fallback evidence only.
- Result: all three `TestBrowser` subtests passed in 6.661 seconds.

This fixture uses one ingress and a probe backend. It does not run two Wire
instances, durable/shared feed state, build expiry, lost-response idempotency,
failed-replica withdrawal, missed-notification recovery, compatible rollback,
or the retirement prompt. Those #65 acceptance items remain open pending the
generated feed and its prerequisites.
