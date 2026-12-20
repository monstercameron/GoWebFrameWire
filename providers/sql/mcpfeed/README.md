# Confirm a delegated feed post across replicas

This integration test uses two Wire servers and PostgreSQL pools with the published MCP and SQL modules. Each server binds the same Werks action. The HTTP requests go through the SDK and the private application review page using Go HTTP recorders. The bearer authenticator and cookie session are test fixtures. PostgreSQL stores real grants, approvals, posts, replay results, events and jobs.

Set `WIRE_POSTGRES_DSN` to a disposable PostgreSQL database with permission to create schemas. From the repository root run `GOWORK=off GOTOOLCHAIN=go1.28rc1 go -C providers/sql/mcpfeed test -race -count=1 -v ./...`. The test skips without a DSN. The database CI job supplies one.

The test rejects a client echo before confirmation, a bad CSRF token and changed content. It races two submissions after confirmation, retries after a lost response and revokes the grant before one more retry. The final database counts must be one post, one outbox event and one scheduled job. A second integration case mounts the pinned MCP Go SDK v1.9.1 (`2026-07-28`) on two Wire servers with separate PostgreSQL pools, discovers `feed_read` at both replicas, and verifies tenant-scoped projected reads and cross-tenant denial.
