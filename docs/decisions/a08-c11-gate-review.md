# A08 and C11 gate review

**Review date:** 2026-12-20  
**Reviewed source:** `b67667ede5df0ba6d4752660584250772e8cf728`  
**Decision:** HOLD both gates. The local evidence below is reproducible, but required predecessors remain open and C11's full production bridge acceptance is not covered by the available fixtures.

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
