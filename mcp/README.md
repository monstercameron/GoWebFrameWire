# Stateless MCP tools

This optional Go module exposes selected Werks queries and explicitly approved actions as MCP tools. It uses the [official Go SDK v1.9.1](https://github.com/modelcontextprotocol/go-sdk/tree/v1.9.1) for Streamable HTTP, per-request protocol metadata, schema generation and mirror validation. The SDK is transitioning from MIT to Apache-2.0. Review its [license](https://github.com/modelcontextprotocol/go-sdk/blob/v1.9.1/LICENSE) and run `go list -m all` here for the dependency graph. The root Wire module remains independent.

## Mounting a resource

1. Create a dedicated `wire.Server` with the same Werks declarations, procedure handlers and admission rules as the application. Register procedures with `wire.WithRegistry` and `wire.WithProcedure`. Set `wire.WithAuthenticator` to the canonical HTTPS resource URL, including its path. Bind limits to the operation and verified client. Keep the app's cookie handler separate.
2. Supply `ResourceConfig` with that URL, a different `ApplicationAudience`, trusted HTTPS `Issuers` and exact browser `Origins`. Set `AllowMissingOrigin` explicitly for non-browser clients. The authenticator must verify a single audience, current issuer, expiry, revocation, subject, tenant, client, grant, revision and narrowed scopes. A provider must reject multi-audience tokens before projecting them to a principal.
3. Call `mcp.New(server, config, options...)` with `mcp.WithQueryTool` or `mcp.WithActionTool` for each selected procedure. Use reviewed Go input and result projections. The service still checks tenant and resource access. The SDK builds schemas at registration. Wire rejects unbound, public and foreign declarations at startup.
4. Mount `Handler()` at the exact resource path and its OAuth metadata path. For `/mcp` the public metadata path is `/.well-known/oauth-protected-resource/mcp`. Preserve the public host at TLS ingress, cap request duration and arrange graceful HTTP shutdown before releasing the Wire server.

## Approving a write

Use `WithActionTool` with a canonical base such as `https://app.example/approve` and an `ActionBinding`. The client must support URL elicitation. Both requests go through the same protected procedure check and limits. A human can take time to decide without keeping a transaction, connection or admission slot open.

1. `Prepare` checks resource access, then saves the exact canonical input and operation ID against the verified tenant, subject, client, grant and revision. Return a random 32-byte reference encoded with unpadded base64url. The SDK sends the human to the configured page with that reference appended.
2. The application authenticates the human independently and confirms the reviewed input on a private, CSRF-protected POST. A client's `accept` response alone grants no permission.
3. `Resume` checks the current grant and stored decision against the exact projected input. Only then does the adapter invoke the action. Use `ApprovalReference(ctx)` as a lookup key. Reject missing references on delegated writes. Consume approval, perform the write and record the replay result in one transaction. A retry may return that stored result after reauthorization.

See the [feed service](../providers/sql/examples/feedcommit/feedcommit.go) for the PostgreSQL transaction. Use one stable operation ID across retries. The application owns transaction correctness and the public result projection.

## Current limits

Only stateless POST requests for protocol `2026-07-28` are supported. The request body and projected JSON result each have a 1 MiB limit. Bound database reads and decoded values independently. Cookies are rejected. Each request gets a fresh SDK server with the currently scoped tool list. The app must supply authorization, rate limits and audit configuration.

The [integration test](server_test.go) exercises discovery, projected results, stale scope denial, developer tool isolation and foreign procedure rejection. `TestProtectEnforcesSignedExactAudienceForSameIssuerAndHost` uses an app-owned HMAC verifier behind a real loopback TLS listener to test the intended MCP audience, the same-issuer/same-host application audience, dual audiences, expiry and an untrusted issuer. This verifier is test-only; production token verification remains application-owned. Run `go test -count=1 ./...` inside this module. The [URL elicitation fixture](elicitation_test.go) checks that the SDK can carry a review request across stateless calls. It uses an in-memory decision to prove that an accepted client response alone cannot execute a tool. The [SQL review page](../providers/sql/pgapproval/page.go) separately handles human confirmation. The [action test](action_test.go) exercises admission and projected dispatch through the SDK with fixture callbacks. The external OAuth provider rehearsal and official MCP conformance suite remain pending.
