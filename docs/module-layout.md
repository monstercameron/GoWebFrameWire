# Go module layout

The root module is the small, portable Wire library:

```text
github.com/monstercameron/GoWebFrameWire
```

It targets Go 1.28 and currently contains standard-library HTTP middleware
helpers. Keep this module free of third-party requirements. An application
that needs only `wire.Chain` should not download provider, site or CLI
dependencies.

The reference site remains a separate nested module at
`github.com/monstercameron/GoWebFrameWire/site`. Its Go 1.25 toolchain and
Werks and Widgets requirements are owned by the site and do not change the
root module's dependency graph. Go commands run from the root do not traverse
the nested module; verify it from `site/` separately.

Future database providers, protocol interoperability adapters and CLI tools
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

On Windows ARM64, Go 1.28rc1 resolved the first pushed root revision as
`v0.0.0-20261220110236-5a6c627824f2`. A standalone module with no replacement
directives verified this dependency and passed the external tests and example.
This checks the HTTP helper only. Repeat with the candidate revision for each
release. From a fresh empty directory, copy `chain_test.go` from that revision
and run the following commands.

```sh
export GOWORK=off
go mod init example.com/consumer
go get github.com/monstercameron/GoWebFrameWire@v0.0.0-20261220110236-5a6c627824f2
go mod tidy
go mod verify
go list -m all
go test -count=1 ./...
```
