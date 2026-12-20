# HTMLeX proxy stream proof

This opt-in native integration test runs HTMLeX 1.3.0 in local Playwright
Chromium against a Go `httptest.Server` whose requests pass through
`wire.Server.Wrap` and `httputil.ReverseProxy`. The first stream fragment is
held until the browser displays it and posts `/ack`; after the second fragment
is visible, the producer remains pending until the browser closes its page.
The test checks that the disconnect reaches the producer and releases it. The
form checks the request marker, multipart submitter, opted-in HTTP 422
validation, successful append and no-JavaScript fallback under a same-origin
content security policy. The probe also checks all seven swap strategies, GET
parameter composition, a `data-htmlex-target` alias and scoped initialization.
Streaming checks cover ordered chunks split inside fragment tags, incomplete
markup at EOF, one operation-ID retry after partial mutation without a
repeated effect, and discarding a superseded response.

Use the existing local HTMLeX checkout and its installed Playwright/Chromium;
the proof downloads no dependencies or browsers. From this directory:

```powershell
$env:GOWORK = 'off'
$env:GOTOOLCHAIN = 'go1.28rc1'
$env:WIRE_FRAGMENTPROBE = '1'
$env:HTMLEX_ROOT = (Resolve-Path ../../../HTMLeX).Path
$env:PLAYWRIGHT_CHROMIUM_EXECUTABLE = '<path to an already installed Chromium executable>'
go test -count=1 -v .
```

Without `WIRE_FRAGMENTPROBE=1`, the test skips, so ordinary package tests do
not require Node, Playwright or Edge. The local run used Edge 159.0.4402.72
(Chromium 159) with Playwright 1.59.1.
The [compatibility notes](../../docs/html-fragments.md) track gaps in G06.
