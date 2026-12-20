# GoWebFrameWire engineering guide

These rules apply to people and agents working in this repository. Wire serves
GoWebFrameWerks applications. Keep the public API small enough that a Werks
developer can predict how to use it and a maintainer can test every guarantee.

## Before changing anything

1. Read the [README](README.md) and the relevant section of [ideas.md](ideas.md).
   Check the [v1.0 acceptance plan](docs/v1.md) for ownership and release proof.
   For transport work, read [PROTOCOLS.md](PROTOCOLS.md). Treat sketches as
   proposals until working code and tests establish the behavior.
2. Check the working tree, installed Go version and affected modules. Preserve
   unrelated changes. Keep edits in Wire unless the task includes another repo.
3. Identify one observable outcome and the smallest way to verify it. For a bug,
   reproduce the failure and add a regression test that exercises the cause.

Wire targets **Go 1.28**. Check the actual toolchain and module directives.
Verify preview features on the target toolchain before relying on them.
Do not silently raise a sibling project's Go requirement.

## Go style and API design

Follow Google's [Go Style Guide](https://google.github.io/styleguide/go/guide),
[Style Decisions](https://google.github.io/styleguide/go/decisions) and
[Best Practices](https://google.github.io/styleguide/go/best-practices).
Use [Effective Go](https://go.dev/doc/effective_go) and the Go project's
[Code Review Comments](https://go.dev/wiki/CodeReviewComments) as references.

- Prioritize clarity, simplicity, concision, maintainability and consistency,
  in that order. Prefer early returns and a straightforward success path.
- Use short, descriptive package names, MixedCaps, consistent initialisms
  (`HTTP`, `RPC`, `URL`, `ID`, `SQL`, `Wasm`) and consistent short receivers.
  Avoid package-name repetition and catch-all utility packages.
- Follow [Werks naming conventions](https://github.com/monstercameron/GoWebFrameWerks/blob/main/docs/api-naming.md).
  Use `New` for the main constructor, `With…` for options and one name per
  operation. Order parameters as context, subject, values, callbacks, then
  `opts ...Option`. Document zero values, ownership and concurrency guarantees.
- Write Go doc comments for packages and exported identifiers. Explain
  invariants, trade-offs and failure behavior. Keep examples runnable.
- Pass `ctx context.Context` first. Propagate cancellation and deadlines to
  downstream work. Use typed accessors for request-scoped context values.
  Keep dependencies explicit and request contexts out of long-lived structs.
- Handle every error. Use lowercase messages without trailing punctuation,
  add useful context and wrap with `%w` when callers should inspect the cause.
  Use `errors.Is` and `errors.As`. Document intentional discards. Reserve
  process exit for the executable entry point.

## Keep the support surface small

1. **Use Go directly.** Start with `net/http`, `httputil.ReverseProxy`,
   `database/sql`, `log/slog` and other standard packages. Avoid pass-through
   wrappers that add another public name without adding behavior.
2. **Reuse public Werks APIs.** Keep app-owned Go contracts shared by Wasm,
   native clients and handlers. Preserve typed procedures, errors, session
   stores and middleware. Keep drivers, secrets and server imports outside
   shared packages. Never copy sibling internals or commit local replacements.
3. **Implement small gaps here.** Prefer a function for one callback. For
   interchangeable behavior, define a narrow interface at the consumer and
   return concrete implementations. Add optional capabilities separately.
   Keep configuration and mutable state per server or app.
4. **Use maintained dependencies for complex work.** Consider correctness,
   security, interoperability and maintenance effort. Use established drivers,
   cryptography and protocol libraries when appropriate. Record the gap and
   choice, review licensing and transitive cost, pin versions in the consuming
   module and isolate optional dependencies behind adapters.

For MySQL, PostgreSQL and SQLite, let the app choose its driver and own the
pool. Reuse Werks' `db.Queryer` where it fits. Keep dialect differences and
provider errors inside adapters. Document migrations and consistency limits.
Run the same behavior tests against every provider claimed to be supported.
Never silently substitute memory for durable storage.

If Werks lacks a capability, record the affected version, a reproduction,
the workaround and when it can be removed. Keep dependencies one-way.
Build any operator UI with public Werks and Widgets APIs, shared design
tokens, accessible controls and localized labels.

## Middleware and protocol behavior

- Keep in-process policy in Wire and host routing in the gateway. Configure
  Werks' resilience primitives and health endpoints through public hooks.
  Keep CLI operations under `fw`. Prefer HTTP/2 Extended CONNECT on Go 1.28.
  Record HTTP/1.1 fallback separately in tests.
- Compose [middleware](ideas.md#programmable-middleware-flows) at startup with
  `func(http.Handler) http.Handler` and `http.ServeMux`. The first wrapper
  enters first and exits last. Call the next handler once or respond and
  return. Use `defer` to release resources on every exit. Keep request state
  out of closures shared by concurrent calls.
- Preserve flushing, cancellation, trailers, upgrades and backpressure.
  Support `http.ResponseController` through `Unwrap` where appropriate.
  Never buffer a whole stream for logging or write a second response after
  commitment. Preserve `http.ErrAbortHandler` semantics.
- Keep HTTP access checks, `rpc.WithMiddleware` and gRPC stream interceptors
  at their respective scopes. An upgrade authenticates a connection. Each
  operation still needs authorization, including batch entries and SSR calls.
  Document which service enforces policy when Wire forwards opaque data.
- Preserve gRPC status, metadata, deadlines, half-close and cancellation.
  HTTP 200 alone cannot establish gRPC success. Cancel one multiplexed call
  without tearing down unrelated calls. Preserve Werks' 426 reload response.
- Assign one retry owner. Default to one attempt. Require replay safety,
  bounded attempts, jitter, a shared deadline and a retry budget. Respect
  `Retry-After`. Never silently repeat a write after an uncertain outcome.

## Security, reliability and operations

- Validate configuration before binding listeners. Reject ambiguous routes
  and missing required providers. Trust forwarded identity and client
  addresses only across explicitly configured trust boundaries.
- Deny protected access by default. Validate credential issuer, audience,
  scope and expiry as applicable. Check tenant and resource ownership at
  the service. Enforce revocation for live subscriptions. Keep CORS,
  cookie CSRF protection and WebSocket Origin checks independent.
- Scope private cache entries and in-flight deduplication by the authorized
  caller, tenant and operation. Distinguish misses, errors and stale writes.
  Keep authoritative records and revocations independent of cache eviction.
- Return safe public errors. Preserve Werks field errors and status codes.
  Correlate structured logs with request IDs. Exclude secrets, cookies,
  tokens, raw query strings and payloads. Bound queues and retention. Expose
  detailed diagnostics only to authorized operators.
- Give every goroutine an owner, cancellation path and completion signal.
  Bound work by requests, active streams and bytes. Avoid external calls,
  blocking I/O and user callbacks under internal locks.
- Keep liveness independent of external services. Report per-app readiness.
  On shutdown, stop admission, drain to a deadline, close upgraded sockets,
  cancel remaining work and wait for owned workers. Close only owned resources.

## Verification before handoff

For documentation changes, check links, examples, configuration and claims
against the referenced APIs. Label proposed signatures. In a planning-only
checkout, do not create a module just to run the commands below.

For Go changes, run these checks in each affected module. Root `./...`
does not cover nested modules. Run `go mod tidy` when imports change and
review the module diff. Never suppress vet findings or weaken a test to pass.

```sh
go version
gofmt -l .
go vet ./...
go build ./...
go test -count=1 ./...
go test -race -count=1 ./...
```

Expect no filenames from `gofmt`. Run race tests on a supported target.
When the local platform lacks race support, report it and use a supported
CI runner when available. Deterministic tests complement the race detector.

| Change | Additional evidence |
| --- | --- |
| Middleware and handlers | Use `httptest` for order, early returns, cancellation, panic cleanup and committed responses. Test flushing and upgrades over real connections. |
| Transport | Exercise affected protocols with real peers. Test all claimed RPC modes, slow readers, disconnects and deadline propagation. A mock alone cannot prove interoperability. |
| Storage and policy | Test tenant isolation, concurrent updates, provider failure, rollback, expiry, replay and restart behavior where applicable. |
| Shared types or Wasm | Vet and build the affected portable packages with `GOOS=js` and `GOARCH=wasm`. Inspect dependencies. Run the reference app in a real browser for browser-visible changes. |
| Parsers and limits | Cover malformed, oversized and boundary inputs. Add fuzz seeds for regressions. |
| Performance | Measure before and after with representative inputs, allocations and load. Report units and distinguish native benchmarks from network latency. |

Use table-driven tests, descriptive subtests, `t.Helper()`, `t.Cleanup()` and
`t.TempDir()`. Show inputs and `got` before `want`. Use channels, fake clocks
or `testing/synctest` for timing. Avoid sleeps as synchronization. Check that
workers exit and listeners, connections and temporary files are released.

## Compatibility and repository hygiene

- Treat exported Go types, provider semantics, configuration, CLI output,
  error codes and wire formats as public contracts. Apply semantic versioning,
  describe migration steps for breaking changes and never reuse a published
  version. Keep docs and examples aligned with the implementation.
- Keep changes focused. Remove obsolete code and temporary artifacts. Use
  relative paths, portable Go tooling and UTF-8. Keep credentials, local
  environment files, binaries, profiles and generated test data out of commits.
- Review the final diff. Report what changed, what was actually verified,
  skipped checks and remaining uncertainty. Distinguish a formatted example,
  a passing unit test and a working end-to-end integration.
