# HTMLeX proxy stream proof

This opt-in native integration test runs HTMLeX 1.3.0 in local Playwright
Chromium against a Go `httptest.Server` whose requests pass through
`wire.Server.Wrap` and `httputil.ReverseProxy`. The producer holds its second
append fragment until the browser displays the first and posts `/ack`. Once
the second append is visible, the browser closes the page while the stream is
still pending; the test checks that this disconnect reaches the producer and
releases it. A separate form
checks the request marker, multipart submitter, opted-in HTTP 422 validation
and one successful append under a same-origin content security policy.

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
not require Node, Playwright or Chromium. The local run used Chromium 151.0.7922.34 with Playwright 1.59.1.
The [compatibility notes](../../docs/html-fragments.md) track gaps in G06.
