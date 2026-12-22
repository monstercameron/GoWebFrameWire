# Go module layout

The root module is the small, portable Wire library:

```text
github.com/monstercameron/GoWebFrameWire
```

It targets Go 1.28. The root uses the standard library and the published
GoWebFrameWerks v1.16.0 module for first-party contracts and routed tunnel
budget, admission, completion and delivery-check options. Werks' RFC 8441
server and proxy support is tested in
[PR #148](https://github.com/monstercameron/GoWebFrameWerks/pull/148), separate
from this released dependency pin. The native server
imports Werks' handler, RPC and identity APIs. The portable HTTP chain uses
only `net/http`. Keep third-party drivers, site tools and gRPC peers isolated.

The reference site remains a separate nested module at
`github.com/monstercameron/GoWebFrameWire/site`. Its Go 1.25 toolchain and
Werks and Widgets requirements are owned by the site and do not change the
root module's dependency graph. Go commands run from the root do not traverse
the nested module; verify it from `site/` separately.

The [console example](../examples/console/README.md) currently uses the public Wire commit `c6ca488`, Werks v1.14.2 and Widgets v0.15.3. Its own module keeps Widgets out of the core server. CI checks native and Wasm builds. The browser test runs separately with Playwright.

The optional [SQL module](../providers/sql/README.md) keeps each database driver in its own package. The current aligned root tuple for MCP, SQL and SQL MCP feed is Wire commit `b67667e` (`v0.1.0-draft.3.0.20261221021408-b67667ede5df`).

The optional [MCP module](../mcp/README.md) uses the same Wire snapshot as SQL and isolates the official Go SDK from the root dependency graph.

The optional [HTTP/3 module](../h3/README.md) owns quic-go, and the optional [ACME module](../acme/README.md) owns `golang.org/x/crypto`. Neither imports Wire. `wire.Serve` accepts them through small interfaces, so the root gains no dependency.

Additional database providers, protocol interoperability adapters and CLI tools
belong in their own modules when they need dependencies beyond the standard
library. Provider modules depend on the root contracts and the driver's
module. Interoperability modules own their protocol libraries and fixtures.
CLI tooling belongs in a separate module and may depend on the root library
and selected adapters. The root module must never depend on those optional
modules, and nested modules must not import one another in a cycle.

## Publication order

Publish the root module first. Publish an adapter or provider only after the
root API it consumes is available. Publish CLI tooling after the root and any
adapters it imports. This dependency order lets each release resolve from a
clean module cache without local replacements. A provider release does not
need to precede the root because the root does not import providers.

## Local integration and consumer verification

When coordinated changes span modules, use an uncommitted, ephemeral
`go.work` at the workspace root to select local module directories. Do not
add `replace` directives to published module files. Remove the workspace file
after integration work. For release and consumer checks, disable workspace
selection so module resolution uses the declared module versions:

```powershell
$env:GOTOOLCHAIN = 'go1.28rc1'
$env:GOWORK = 'off'
go version
go -C path\to\consumer mod tidy
go -C path\to\consumer test ./...
```

The root's external-package `chain_test.go` imports Wire by its module path
and exercises it through `net/http`, `net/http/httptest` and ordinary
middleware functions. This anchors the package boundary without adding a
consumer dependency.

## Clean consumer evidence

On Windows ARM64 with Go 1.28rc1 and an empty module cache, bare `go get`
selected `v0.1.0-draft.3` via the default proxy. A consumer ran `wire.Chain`,
verified its response header and returned HTTP 204. CI repeats the public
installation in an external module. For the same test, copy `wire/chain_test.go`
to a fresh directory and run the following commands.

```sh
export GOWORK=off
go mod init example.com/consumer
go get github.com/monstercameron/GoWebFrameWire/wire
go mod tidy
go mod verify
go list -m all
go test -count=1 ./...
```
