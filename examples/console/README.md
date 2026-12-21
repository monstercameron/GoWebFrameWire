# Widgets console

This example is a separate Go module. It uses Werks v1.15.1, Widgets v0.15.3 and the immutable Wire commit in [go.mod](go.mod). The shared status and draft types come directly from Wire. Use Go 1.28rc1 with `GOWORK=off`.

## Protected dashboard

Mount the [operator monitor](../../docs/api.md#operator-monitor) on the private mux using its exact Werks stream path. Configure your app's authenticator, role and app access check, and authoritative session revision lookup. Protect the page itself and use `Cache-Control: private, no-store`. Keep credentials and operator data out of shared shell and boot data.

In a client-only Werks route, use the route's owner context. The default Wasm transport sends the same-origin session cookie. A native caller supplies the RPC client and base URL through the context.

```go
snapshot := console.LiveSnapshot(ctx, "feed-a")
return console.Dashboard(ctx, snapshot.Get)
```

The subscription makes a single attempt and clears its view on termination or access loss. Dispose the owner on navigation, sign-out or change of identity. Start a fresh subscription for the next operator. Use one monitor per app. Counts cover the application instance, while delegated activity is tenant-filtered and bounded. The correlation column shows a request ID. Cross-service trace export and durable audit remain separate responsibilities.

## Draft review

Mount `console.SuggestionReview(ctx, editor)` with an application-owned [draft editor](../draftreview/). Stage a validated suggestion before mounting, or remount the review when a new run completes. Controls update the local view, reject stale callbacks and group a suggestion as one undoable edit. No control publishes a post. Publication and compensation require separate application authorization and explicit confirmation.

## Verification

From the repository root run `go -C examples/console test -count=1 ./...`. For a real browser run, install Playwright and its Chromium browser outside the module and point `PLAYWRIGHT_MODULE` at the installed Playwright package. Set `CHROMIUM_PATH` only to override the bundled browser.

```powershell
$env:GOWORK = 'off'
$env:GOTOOLCHAIN = 'go1.28rc1'
$env:WIRE_CONSOLE_BROWSER = '1'
go -C examples/console test -count=1 -timeout=120s -run '^TestBrowserConsole$' -v .
```

The [browser test](browser_native_test.go) builds the Wasm entry point in a temporary directory and starts a loopback-only test server. It uses a fixture cookie and test-only revocation route. Never mount these handlers in a deployed app. Chromium checks a typed draft preview that ends without a terminal event, verifies the draft stays unchanged and no second request starts, then checks accessible buttons, escaped text, undo and redo, a single operator connection across revocation, and zero CSP violations. Native tests cover the role and session boundaries separately.
