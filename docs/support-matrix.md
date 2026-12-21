# Support matrix

This is the evidence available in this checkout. A passing unit test is not a deployment qualification. The repository remains experimental at v0.2.0; see [issue #66](https://github.com/monstercameron/GoWebFrameWire/issues/66) and its prerequisites #61–65.

| Area | Supported claim | Evidence | Untested or limitation |
| --- | --- | --- | --- |
| Go | Go 1.28rc1, the repository directive and CI toolchain | [root module job](../.github/workflows/root.yml), [`go.mod`](../go.mod) | No stable Go 1.28 release has been qualified here; no earlier Go version is claimed. |
| Werks | v1.16.0 pinned by root module; exact refs can be selected | [module tests](../.github/workflows/root.yml), [compatibility workflow](../.github/workflows/compatibility.yml) | Cross-project acceptance and a released compatibility window remain open. |
| Widgets | v0.15.3 is the compatibility workflow default | [compatibility workflow](../.github/workflows/compatibility.yml) | Widgets behavior is not exercised by a generated production feed. |
| SQLite | File-backed SQLite via modernc.org/sqlite v1.64.0 | [SQL module job](../.github/workflows/root.yml), [`TestOpenFileReopenAndForeignKeys`](../providers/sql/sqlite/sqlite_test.go#L15), [`TestApplyLifecycleAndReopen`](../providers/sql/migrate/apply_test.go#L15) | No cross-platform filesystem qualification or production load result. |
| PostgreSQL | PostgreSQL 17 in CI | [SQL service job](../.github/workflows/root.yml), [`TestTwoReadersRecoverCommittedEventAfterInstanceCrash`](../providers/sql/pgevent/recovery_test.go#TestTwoReadersRecoverCommittedEventAfterInstanceCrash) | Managed-service variants, failover, PITR and production restore objectives are untested. Restore drill requires `WIRE_TEST_RESTORE=1`. |
| MySQL | MySQL 8.4 in CI | [SQL service job](../.github/workflows/root.yml), [`TestInterruptedTransactionRollsBackAndPoolRecovers`](../providers/sql/mysql/mysql_test.go#L109) | Other versions, managed variants and sustained load are untested. |
| OS/architecture | Linux amd64 CI; local development may use Go-supported hosts | [root workflow](../.github/workflows/root.yml) | Windows, macOS, ARM64 and other architectures are not CI-qualified. |
| Browser | Chromium via Playwright 1.59.1 for passkey and fragment integration fixtures | [Chromium CI step](../.github/workflows/root.yml), [fragment probe](../internal/fragmentprobe/README.md) | Firefox, WebKit, mobile browsers and production ingress are untested. |
| HTTP/1.1 | HTTP/1.1 WebSocket Upgrade and hijacking paths have focused tests | [`TestChainHijackOverHTTP11`](../wire/chain_http_test.go#L175), [`TestTunnelSelectsSupportedProtocolFromOrderedOffers`](../tunnel/tunnel_native_test.go#L436) | External proxy behavior is untested. |
| HTTP/2 | TLS test-server transport and response-controller behavior | [`TestChainResponseControllerFlushAndTrailersOverHTTP2`](../wire/chain_http_test.go#L90) | Deployment ingress and every intermediate hop are untested. |
| HTTP/2 Extended CONNECT | Application socket test enables the protocol; Wire tunnel support is not release-qualified | [`TestExtendedConnectOverHTTP2`](../socket/socket_test.go#L243) | Go 1.28rc1 requires `GODEBUG=http2xconnect=1` in test peer; deployed proxies and end-to-end browser tunnel are untested. |
| Module stability | All modules are experimental at v0.2.0; root package is primary import path, optional adapters are separately versioned | [install instructions](../README.md#install), [module layout](module-layout.md) | No v1 stability guarantee. API, config, provider and wire-format changes may require migration. |

`root.yml` runs module vet/build/test/race checks and SQL, passkey, S3 and MCP integration jobs. The [compatibility workflow](../.github/workflows/compatibility.yml) runs on pull requests and can be dispatched with explicit upstream refs. Neither workflow proves the complete release rehearsal.
