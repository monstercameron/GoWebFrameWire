# A08 and C11 gate review

**Review date:** 2026-12-20  
**Reviewed source:** `b67667ede5df0ba6d4752660584250772e8cf728`  
**Current decision:** A08 PASS on 2026-12-21, see [the update](#update-2026-12-21-a08). C11 PASS on 2026-12-21, see [the update](#update-2026-12-21-c11).  
**Decision on the review date:** HOLD both gates. The local evidence below is reproducible, but required predecessors remain open and C11's full production bridge acceptance is not covered by the available fixtures.

## A08 — architecture and reproducible build baseline

Required predecessors and current GitHub state at review:

| Issue | State | Gate consequence |
| --- | --- | --- |
| #7 A01 | Closed | Complete |
| #8 A02 | Closed | Complete |
| #9 A03 | Closed | Complete |
| #10 A04 | Open | Security, identity and data-handling decision is not accepted |
| #11 A05 | Open | Reproducible resource envelope and recovery windows are not accepted |
| #12 A06 | Closed | Complete |
| #13 A07 | Closed | Complete |

Reproducible artifact check on Windows/arm64 with `go1.28rc1` and `GOWORK=off`:

```powershell
go build -C interop/native -trimpath -buildvcs=false -o <clean-dir-a>\native.exe .
go build -C interop/native -trimpath -buildvcs=false -o <clean-dir-b>\native.exe .
Get-FileHash <clean-dir-a>\native.exe,<clean-dir-b>\native.exe -Algorithm SHA256
```

Both independently emitted 678,612-byte executables had SHA-256
`862978C04A4F7CCA267F7ACD2678EB38400FF61D2C476A59D0BD62B79A6F6D54`.
The temporary output directories were removed after comparison. This proves
repeatability for this isolated native fixture and toolchain invocation. It
does not establish a cross-machine or cross-platform reproducible build.

The existing CI module workflow runs the module tuple check, module tidy
checks, vet, build, tests and Linux race tests. The resource plan explicitly
labels its deployment limits as proposed and unmeasured; see
[`budgets.md`](../budgets.md). Therefore toolchain and build evidence does not
resolve the missing A04 security decision or A05 resource/recovery decision.

**A08 result: HOLD.** Reopen review after #10 and #11 close with accepted
decision records and predecessor evidence. Then check all A outcomes and
assign any remaining upstream capability to its consuming issue.

## C11 — browser and independent native service

Required predecessors and current GitHub state at review:

| Issue | State | Gate consequence |
| --- | --- | --- |
| #28 C01 | Closed | Complete |
| #29 C02 | Closed | Complete |
| #30 C03 | Open | Selected production ingress HTTP/2 proof is incomplete |
| #31 C04 | Open | Production bridge per-OPEN authorization/routing is incomplete |
| #32 C05 | Closed | Complete |
| #33 C06 | Closed | Complete |
| #34 C07 | Open | Revocation, stale delivery and shutdown stream proof is incomplete |
| #35 C08 | Closed | Complete |
| #36 C09 | Closed | Complete |
| #37 C10 | Open | Per-call trace propagation evidence is incomplete |

Real browser fixture run (Go `go1.28rc1`, Windows/arm64, Node `v26.13.0`,
Playwright `1.59.1`, Chromium product `151.0.7922.34`; isolated loopback TLS):

```powershell
$env:GOWORK='off'
$env:GOTOOLCHAIN='go1.28rc1'
$env:GODEBUG='http2xconnect=1'
$env:WIRE_INGRESS_BROWSER='1'
go test -C interop/ingress -count=1 -timeout=110s -v -run '^TestBrowser$' .
```

Result: PASS, 11.91 seconds. `TestBrowser/typed` ran the Wasm unary client
through two observed HTTP/2 CONNECT hops. The independent fixture backend
returned HTTP/2 gRPC status 0 and `Probe-Result: typed-unary-ok`; the browser
decoded `typed-browser-response`. `TestBrowser/echo` also passed across two
CONNECT hops. `TestBrowser/fallback` separately passed with the second hop
observed as HTTP/1.1 Upgrade (status 101); it is not counted as HTTP/2 proof.
Playwright was installed into a disposable temp directory because the
documented sibling package path was absent, and that directory was deleted.

The fixture's [`README`](../../interop/ingress/README.md) explicitly scopes
this as a reference ingress probe. It does not invoke Wire's production
`tunnel.Bridge`, and does not prove browser calls for all four gRPC modes,
production method authorization, slow-client isolation or backend-restart
recovery. The independent native fixture's all-four-mode tests run over
HTTP/2, but that does not close the browser-to-production-bridge gap.

**C11 result: HOLD.** Wait for #30, #31, #34 and #37, then run the complete
acceptance matrix against the selected production ingress and independent
service. The two-hop Wasm fixture is supporting evidence only.

## Overall decision

Do not mark either gate ready to close. The verified local build and browser
results are bounded to the recorded artifacts and fixture paths. No passing
claim is made for unresolved predecessors or unexercised production behavior.

## Update 2026-12-21: A08

**Result: PASS.** Reviewed at `973cad6` on `release/v0.4.0` with Go 1.28rc1 on linux/arm64. All seven A predecessors (#7–#13) are met.

| Predecessor | Evidence |
| --- | --- |
| #7, #8, #9, #12, #13 | Closed with evidence before this review |
| #10 A04 | Closed by #174. [`trust-boundaries.md`](../trust-boundaries.md) names the test behind each fail-closed scenario |
| #11 A05 | [`budgets.md`](../budgets.md) sets the hardware, limits, units, measurement method and soak length before testing. `TestReferenceValidate` rejects 15 inconsistent settings, including a retry window longer than its replay record and propagation longer than the shutdown budget |

- **Reproducible build:** two clean builds of `interop/native` with `-trimpath -buildvcs=false` produced the same SHA-256, `6025a0545ff8528cec1cd0d57f6b0907db18733f5f0a64efac946b2c4acdbdee`. This repeats on one machine and toolchain. It is not a cross-platform claim.
- **Minimum app:** the root module depends only on the standard library and Werks. Drivers, gRPC, S3 and MCP stay in nested modules.

A05 asked for budgets to be set before testing, so passing it does not claim that any target has been measured. Measurement belongs to #63.

### Open upstream work and its owner here

| Upstream | Consuming issue |
| --- | --- |
| Werks [#95](https://github.com/monstercameron/GoWebFrameWerks/issues/95), generated feed (closed in v1.20.0) | #60, then #61 and #66: the template still has no MCP endpoint and no worker |
| Werks [#96](https://github.com/monstercameron/GoWebFrameWerks/issues/96), exact-version release checks (closed in v1.20.0) | None; Wire runs its own in #62 |
| Werks [PR #152](https://github.com/monstercameron/GoWebFrameWerks/pull/152), deferred replay responses | #79 |

### Risks carried forward

- Go 1.28 is a release candidate. #67 requires a stable toolchain and a rerun of the evidence.
- Every performance value in `budgets.md` is an unmeasured target until #63 runs on the reference hardware.

## Update 2026-12-21: C11

**Decision: PASS.** All ten predecessors, #28 to #37, are closed as completed. The gap that held this gate, browser calls through the production `tunnel.Bridge`, is now covered by [`TestBridgeBrowser`](../../interop/ingress/bridge_browser_test.go).

The path is a Wasm client in Chromium, the reference ingress, Wire's bridge and an independent grpc-go service over TLS HTTP/2. A native grpc-go client makes the same calls, and the results are compared.

| Acceptance | Evidence |
| --- | --- |
| Four method modes, trailers and non-OK details | `bridge-run` compares browser and native results |
| Metadata | `metadata` and `metadata-refused` |
| Early data | `early-data`: the first bidi reply arrives before the browser closes its send side |
| Permissions | `permissions`: refused calls open no backend connection |
| Two CONNECT hops | Every upgrade on both hops must be an HTTP/2 Extended CONNECT |
| HTTP/1-only success fails | `http1-fallback-fails` |
| Slow-client isolation | `slow-reader`: a call completes beside an unread 4 MiB stream |
| Backend restart, no duplicate effect | `restart`: the held call runs once, and the next call succeeds |
| Revocation during a stream | `revoke-open-stream` |
| No leaked worker | The goroutine count returns to its baseline |

Run on Linux/arm64 with Go 1.28rc1, Node v22.24.0 and Playwright Chromium build 1217: `go test -race -count=3` passed in 173.5 s, from a clean clone. The module pins Wire commit `973cad6` and Werks v1.18.0 with no local replacement.

Risks carried forward:

- CI compiles this matrix but does not run it yet. Until the `passkeys-browser` job runs it, rerun it locally before a release.
- The ingress is the reference one in this repository. A different proxy needs its own run.
- The stalled stream fits within the bridge's buffers. `TestRoutedTunnelQueueBudgetsKeepFastCallsMoving` covers exhausting them natively, not in the browser.
- Werks' typed client does not expose response headers, or trailers on a successful unary call, so those two are not compared.
- Load and long soaks remain in #63.
