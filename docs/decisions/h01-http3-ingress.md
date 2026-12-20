# H01: HTTP/3 at the public ingress

**Decision: stop before adding Wire support.** Revisit after a production
ingress and browser pair is selected and can be tested over reachable QUIC.
HTTP/3 remains an optional pages and static-assets capability. Keep the
reference service hop on HTTP/2 and preserve HTTP/2 and HTTP/1.1 fallback.

## Scope

Issue [#76](https://github.com/monstercameron/GoWebFrameWire/issues/76) asks
whether HTTP/3 should be tested at the public ingress, with the existing
ingress owning TLS. The repository has no selected production ingress. The
`interop/ingress` fixture is a loopback HTTP/2 Extended CONNECT probe, not a
QUIC ingress. It generates its own test certificate and does not establish a
deployment TLS or UDP policy.

## Experiment

On 2026-12-20, a temporary loopback comparison server used one generated
certificate for TLS HTTP/2 and HTTP/3, advertised HTTP/3 with `Alt-Svc`, and
served one cacheable static response with an ETag. The prototype used
quic-go v0.54.1. It was kept under the OS temporary directory and removed
afterward.

Environment: Go `go1.28rc1 windows/arm64`, Node.js `v26.13.0`, Playwright
`1.59.1`, Chromium `151.0.7922.34` (`chromium-1234`), Windows `windows/arm64`.

With Chromium's normal QUIC behavior, three navigations and a conditional
request reached the HTTP/2 handler. One cold navigation took 170.29 ms, the
next took 54.51 ms, and the conditional request returned 304 with the same
ETag and `Cache-Control: public, max-age=60`. These are single loopback
observations, not a performance comparison or evidence that HTTP/3 was
advertised and selected. Forcing Chromium to use QUIC failed with
`net::ERR_QUIC_PROTOCOL_ERROR` before a request reached the HTTP/3 handler.
The experiment therefore produced no HTTP/3 cold or warm timings, no
protocol-parity result, and no test of a blocked UDP path or advertisement
withdrawal.

The QUIC attempt shows that this host and temporary endpoint did not provide
usable browser-to-HTTP/3 evidence. It does not show whether the cause was the
local QUIC setup, browser configuration, or platform networking, and it says
nothing about a production ingress. No production certificates or ingress
settings were changed.

## Compatibility and cost

HTTP/3 would add a QUIC implementation and UDP listener to the public edge,
plus browser and ingress compatibility work. Wire should not own certificate
issuance or renewal. The current evidence does not establish a latency gain,
reachable-only advertisement, cache and validator parity over HTTP/3, or
continued service after UDP becomes unavailable. There is no basis to add a
Wire API or claim HTTP/3 support.

## Reopen criteria

Repeat this evaluation on the selected real ingress with its exact image and
configuration and a supported browser. Record cold and warm page and asset
requests, negotiated protocols, cache and validator behavior, and repeated
measurements. Then block UDP at the ingress boundary, confirm HTTP/3
advertisement is withdrawn, and verify HTTP/2 and HTTP/1.1 still work. Keep
the same ingress TLS owner throughout. Make a go decision only if these checks
show a measurable benefit without changing Wire's certificate ownership.
