# Rolling update and rollback rehearsal

The rehearsal extends the feed proof that Werks keeps in
`scripts/downstream/feedproof`. CI checks out the exact Werks release, applies
[`feedproof.patch`](feedproof.patch) and adds
[`rolling_test.go`](testdata/rolling_test.go). Nothing from Werks is copied
here except the patch context.

The patch makes three changes:

- The new deployment uses published Werks v1.21.0 and the Wire version in
  `FEEDPROOF_WIRE`. The old deployment uses Werks v1.19.0 and Wire v0.4.0.
- The app applies [`rollout.Window`](../../../rollout/window.go) to tunnel and
  HTTP calls, keeps the adjacent build's assets, withdraws readiness before it
  drains and wakes subscriptions from PostgreSQL notifications.
- The browser stops dialing and shows a prompt when its build is retired.

An ingress in the test polls `/readyz` and moves traffic away from an instance
that stops being ready. A native client writes continuously, and a native
subscriber and the browser tabs must receive every event once, in order.

A [recorded run](../../../rollout/evidence/65-rolling-rehearsal.md) lists the exact
versions, results and limits.

## Run it

You need Linux, a C compiler for the race detector, Chrome and a PostgreSQL user
that may create databases. From a directory that holds both checkouts:

```sh
git -C werks checkout v1.21.0
git -C werks apply ../wire/interop/feed/rehearsal/feedproof.patch
cp wire/interop/feed/rehearsal/testdata/rolling_test.go werks/scripts/downstream/feedproof/
cd werks/scripts/downstream/feedproof
export GOTOOLCHAIN=go1.28rc1 GOPRIVATE=github.com/monstercameron/GoWebFrameWire
export FEEDPROOF_RACE=1 FEEDPROOF_REQUIRE=1
export FEEDPROOF_WIRE="$(GOWORK=off go list -m -f '{{.Version}}' github.com/monstercameron/GoWebFrameWire@main)"
export FEEDPROOF_CHROME=google-chrome FEEDPROOF_DSN='postgres://USER:PASSWORD@HOST/postgres'
export REHEARSAL_ARTIFACT="$PWD/rehearsal.json"
go test -count=1 -timeout=30m -v -run '^TestRollingRehearsal$' .
```

`rehearsal.json` holds versions, build hashes, drains, ingress moves, write
counts and per-phase results. Its `werksCommit` says "with uncommitted changes"
because the patch is applied to the checkout. `rehearsal-trace.json` holds the redacted requests
and server logs. The test fails if either file contains a credential, a draft or
a post.
