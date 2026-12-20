# Stateless MCP queries

This optional Go module exposes selected Werks queries as read-only MCP tools. It uses the [official Go SDK v1.9.1](https://github.com/modelcontextprotocol/go-sdk/tree/v1.9.1) for Streamable HTTP, per-request protocol metadata, schema generation and mirror validation. The SDK is transitioning from MIT to Apache-2.0. Review its [license](https://github.com/modelcontextprotocol/go-sdk/blob/v1.9.1/LICENSE) and run `go list -m all` here for the dependency graph. The root Wire module remains independent.

## Mounting a resource

1. Create a dedicated `wire.Server` with the same Werks declarations, query handlers and admission rules as the application. Register procedures with `wire.WithRegistry` and `wire.WithProcedure`. Set `wire.WithAuthenticator` to the canonical HTTPS resource URL, including its path. Bind limits to the operation and verified client. Keep the app's cookie handler separate.
2. Supply `ResourceConfig` with that URL, a different `ApplicationAudience`, trusted HTTPS `Issuers` and exact browser `Origins`. Set `AllowMissingOrigin` explicitly for non-browser clients. The authenticator must verify a single audience, current issuer, expiry, revocation, subject, tenant, client, grant, revision and narrowed scopes. A provider must reject multi-audience tokens before projecting them to a principal.
3. Call `mcp.New(server, config, options...)` with one `mcp.WithQueryTool` per selected query. Use reviewed Go input and result projections. The service still checks tenant and resource access. The SDK builds schemas at registration. Werks verifies the exact declaration at invocation. An unbound or foreign query fails at call time.
4. Mount `Handler()` at the exact resource path and its OAuth metadata path. For `/mcp` the public metadata path is `/.well-known/oauth-protected-resource/mcp`. Preserve the public host at TLS ingress, cap request duration and arrange graceful HTTP shutdown before releasing the Wire server.

## Current limits

Only stateless POST requests for protocol `2026-07-28` are supported. The request body and projected JSON result each have a 1 MiB limit. Bound database reads and decoded values independently. Cookies are rejected. Each request gets a fresh SDK server with the currently scoped tool list. The app must supply authorization, rate limits and audit configuration.

The [integration test](server_test.go) exercises discovery, projected results, stale scope denial, developer tool isolation and foreign procedure rejection. Run `go test -count=1 ./...` inside this module. The [URL elicitation fixture](elicitation_test.go) checks that the SDK can carry a review request across stateless calls. It uses an in-memory decision to prove that an accepted client response alone cannot execute a tool. The [SQL review page](../providers/sql/pgapproval/page.go) separately handles human confirmation. Production mutation dispatch linking these steps, an external OAuth provider rehearsal and the MCP conformance suite are still pending.
