# Native htmx and HTMLeX support

**Development preview · Go 1.28rc1.** A team can build the same feed with standard HTML forms, [htmx](https://htmx.org/) or [HTMLeX](https://github.com/monstercameron/HTMLeX). Go handles the request, runs the existing Werks procedure and renders the result. A page using either enhancement loads its chosen browser library and can work without Wasm, Node or a second application server. Without JavaScript, ordinary links and forms still work.

The browser targets are [htmx 2.0.11](https://github.com/bigskysoftware/htmx/blob/v2.0.11/src/htmx.js) and [HTMLeX 1.3.0](https://github.com/monstercameron/HTMLeX/blob/b9add40725b95b914d06dda4a7fef9d3b213a50b/README.md). Pin the assets separately. The [Go integration test](../fragment/submit_native_test.go) exercises URL-encoded and multipart requests against one protected action. Browser behavior, including DOM disposal, requires separate verification.

## One operation, three responses

Use the same typed `shared.CreatePost` action, validator, authorizer, transaction, event and post-row component in every case. A normal `http.ServeMux` maps HTTP routes to the registered action. The application converts bounded form fields into its existing Go request type. Invoke the registered procedure with `rpc.Invoke`, the current request context and `server.Binding()`. Render only the authorized result.

| Caller | How to recognize it | Success | Invalid form |
| --- | --- | --- | --- |
| Plain form | `POST /posts` | 303 to `/feed` after committing | HTTP 422 with the form and accessible errors |
| htmx | `POST /posts` with `HX-Request: true` | HTTP 200 with the new row, an out-of-band counter and an optional `HX-Trigger` | HTTP 422 with the reviewed swap configuration below |
| HTMLeX | `POST /parts/htmlex/posts` | HTTP 200 with targeted `fragment` blocks and optional `Emit` | HTTP 200 with `status="422"` on the error fragment |

These routes also work with older HTMLeX clients. For a shared URL, enable `request-marker` on the HTMLeX 1.3 control and call `fragment.Negotiate(w.Header(), r)` before any mutation. Serve the returned Document, HTMX or HTMLeX variant. Respond with 400 on conflicting markers. A history restore without a conflict selects the document. Requests without markers use the ordinary form route. Neither the marker nor the form encoding establishes identity.

### htmx

```html
<form method="post" action="/posts" hx-post="/posts"
      hx-target="#feed" hx-swap="beforeend">
  <!-- Include the application's CSRF and operation ID fields. -->
  <label>Post <input name="body" required></label>
  <button type="submit">Publish</button>
</form>
```

Return a row for the requested swap and a separate top-level element for the count. The page supplies the matching `feed`, `count` and `errors` IDs.

```html
<li id="post-42">Ship the docs</li>
<span id="count" hx-swap-oob="outerHTML">12</span>
```

- Treat `HX-Target`, `HX-Trigger`, `HX-Current-URL` and `HX-Boosted` as hints. A history restore on a navigable route returns the full document, including when `HX-Request` is present. Set `historyRestoreAsHxRequest` to false. Define boosted navigation separately from row swaps.
- htmx [skips 4xx swaps by default](https://github.com/bigskysoftware/htmx/blob/v2.0.11/src/htmx.js#L264-L269). For this form, opt into a narrow 422 swap rule before the generic error rule. Set `HX-Retarget: #errors` and `HX-Reswap: innerHTML`. Keep other error statuses unchanged. A stock-runtime profile can use a successful validation view with the same retargeting when explicitly chosen.
- Support `HX-Trigger`, `HX-Push-Url`, `HX-Replace-Url`, `HX-Redirect` and `HX-Refresh` for explicitly selected behavior. Send htmx navigation headers on a non-redirect response. Use 204 when no swap is intended. Keep normal browser redirects independent.

### HTMLeX

```html
<form method="post" action="/posts" post="/parts/htmlex/posts">
  <!-- Include the same CSRF and operation ID fields. -->
  <label>Post <input name="body" required></label>
  <button type="submit">Publish</button>
</form>
```

The enhanced endpoint selects the destination in the response. Omitting the form's native `target` avoids opening a named browsing context during an ordinary submission.

```html
<fragment target="#feed(append)"><li id="post-42">Ship the docs</li></fragment>
<fragment target="#count(innerHTML)">12</fragment>
```

- Support the runtime's `get`, `post`, `put`, `patch` and `delete` attributes. GET carries query values. Other verbs use FormData. Keep native fallback methods GET or POST. Support all seven [target strategies](https://github.com/monstercameron/HTMLeX/blob/bd0c84e599dad0265cc41474ea8cfcd425ad2043/src/public/src/dom.js#L12-L34) using bounded, server-selected targets.
- For field errors, `htmlex.Write` preserves HTTP 200 with `status="422"` on the error fragment. On a same-origin form with `validation="422"`, the [1.3 runtime](https://github.com/monstercameron/HTMLeX/blob/b9add40725b95b914d06dda4a7fef9d3b213a50b/src/public/src/actions.js) also accepts real HTTP 422 HTML. Call `htmlex.WriteValidation` with only `WithStatus(422)` fragments on an explicitly configured validation route. The request marker alone does not imply this capability. Keep authentication failures, denials, throttling and outages at their real HTTP status.
- For buffered success, optionally send `Emit: feed:changed` after commit. Avoid also publishing the same signal on the control. Restrict names and delays. Polling, subscriptions, loading indicators and sequential actions belong to the existing client runtime. Its `socket` integration uses Socket.IO and requires a separate compatible service.
- For streaming reads, write one complete, non-nested block at a time. Use `http.NewResponseController(w).Flush()`, respect backpressure and cancellation, and keep total output within the 1 MiB adapter limit. Configure a smaller application budget for clients with a lower buffer limit. Do not mix fallback HTML into a fragment stream. Earlier swaps may already be visible when a later write fails. Never stream tentative mutations or promise atomic multi-target updates.

## Framework boundaries

**Werks** renders typed `h.Node` values with request locale, escaped text, scoped identity and CSS collection. [Boost frames](https://github.com/monstercameron/GoWebFrameWerks/blob/v1.10.1/app/boost_native.go#L115-L155) use a Werks-specific wrapper and CSS payload. [RenderNodeSSR](https://github.com/monstercameron/GoWebFrameWerks/blob/v1.10.1/app/ssr.go#L283-L310) can append persistence data. Wire calls the public `(*app.App).RenderFragment` in Werks v1.14.2 to omit document state by construction. Keep Boost and the JSON auto bridge compatible with their existing clients.

**Wire** offers independent, optional [htmx](api.md#htmx) and [HTMLeX](api.md#htmlex) packages. Share only rendering and HTTP safety logic internally. Use `net/http`, `html/template` where appropriate for fixed wrappers, and public Werks APIs. No global detection middleware, runtime fork or provider dependency in Werks core.

**Widgets** supplies the same server-renderable rows, error summaries and counters. Use `kit.Common.Attrs` where a control forwards attributes to the correct element. Preload the CSS needed by later swaps in the page stylesheet. Keep forms functional with actual names, labels, submit controls and a live error region. Wasm-dependent controls require an explicit island with mount and disposal support.

## Safety and ownership

- Give each subtree one owner. Start with separate htmx and HTMLeX pages. Keep enhanced controls out of Werks Boost interception, event replay and Wasm-managed DOM. Never replace a live island without first disposing its owner. Prevent double delivery when live subscriptions echo a newly appended post. Reconcile by post ID.
- Load pinned same-origin assets and an external initializer. For htmx disable eval, response script execution and injected indicator styles. For HTMLeX load the ESM dependency graph and call `initHTMLeX` once. Keep Werks' [attribute restrictions](https://github.com/monstercameron/GoWebFrameWerks/blob/v1.10.1/sanitize/sanitize.go#L284-L302). Use external event listeners for lifecycle events. Never make exceptions for `on*` attributes or execute scripts from swapped markup.
- Validate every enhanced URL as a same-origin application path. Standard `h.Attr` URL handling does not cover arbitrary library verbs. Select targets, event names and navigation destinations from trusted configuration. Never interpolate untrusted selectors, response headers or HTML.
- Apply body limits before parsing, including multipart uploads. Enforce CSRF and origin checks on cookie-authenticated writes before local dispatch. Verify tenant, identity and current permissions for every action. Derive the author on the server. Retain one operation ID across retries, issue a fresh ID for the next intentional submission and disable automatic write retries by default.
- Send `text/html; charset=utf-8` and `nosniff`. Merge `Vary` on **every** representation sharing a URL, including full documents. Include `HX-Request`, `HX-History-Restore-Request` and any other header that changes the representation. Keep validators distinct. Default private responses to `private, no-store`. Disable htmx history snapshots and HTMLeX response caching for protected content.
- Apply the [HTTP compression policy](../PROTOCOLS.md#compression) after choosing the page or fragment. Merge `Accept-Encoding` into `Vary` alongside the htmx fields. Keep streamed fragments uncompressed by default. Track the equivalent Express behavior in [HTMLeX #14](https://github.com/monstercameron/HTMLeX/issues/14).
- On failed writes or ambiguous disconnects, reconcile through an authorized read before offering retry. Never send an entire shell into a fragment target.

## Reproduce the browser checks

Run `go test -count=1 ./fragment ./htmx ./htmlex ./internal/fragmenthttp` with Go 1.28rc1 and `GOWORK=off`. The browser tests opt in separately. They start temporary loopback HTTP servers and a Go reverse proxy.

### Current browser evidence

| Profile | Client version | Browser and path | Verified behavior | Still unverified |
| --- | --- | --- | --- | --- |
| Plain form and htmx | htmx 2.0.11 | Microsoft Edge 159.0.4402.72 (Chromium 159), Go backend through `httputil.NewSingleHostReverseProxy` | Native GET/POST without JavaScript, submitter value, accessible 422 and 303; targeted 422 swap, escaped row and out-of-band counter, 204 without swap, full-document history restore, fragment CSS preload, subtree disposal, and no CSP or page errors. Two isolated browser contexts request a private personalized response through the same URL; gzip decoding returns only the context's own content and the response is `private, no-store` with `Vary: Cookie`. Each HTMX response event fires exactly once. | None for the exercised buffered profile. |
| HTMLeX | HTMLeX 1.3.0 | Microsoft Edge 159.0.4402.72 (Chromium 159), Wire handler and Go reverse proxy | Native fallback, multipart submitter and opted-in 422; all seven swap strategies, target alias, scoped initialization and GET query composition; split chunks, incomplete EOF, operation-ID retry without a repeated effect, stale response discard, and producer cancellation and join on page close. Two isolated browser contexts request the same private URL; gzip decoding returns only each context's own fragment and the response is `private, no-store` with `Vary: Cookie`. Each HTMLeX response signal fires exactly once. No CSP or page errors. | None for the exercised buffered profile. |

These fixtures exercise separate profiles through real loopback Go reverse proxies. The private endpoint deliberately serves the same URL to distinct browser contexts; it verifies gzip decoding, `private, no-store`, `Vary: Cookie` and absence of the other context's personalized bytes. Both browser profiles count their response event/signal and require exactly one dispatch. The browser cannot expose the forbidden `Content-Encoding` response header, so the Go test also sends an explicit gzip request through the proxy and checks the encoded bytes and decoded content. Compression and cache isolation are covered for the buffered private fragment case; streaming remains identity encoded.

For htmx, install `htmx.org@2.0.11` and `playwright@1.59.1` in a separate directory with npm. Provision Chromium using Playwright or set `CHROMIUM_PATH` to a compatible executable. Run from the Wire root, setting `assets` to the dependency directory.

```sh
export WIRE_HTMX_JS="$assets/node_modules/htmx.org/dist/htmx.min.js"
export PLAYWRIGHT_MODULE="$assets/node_modules/playwright"
go test -v -count=1 ./internal/htmxprobe
```

The [htmx fixture](../internal/htmxprobe/probe_test.go) checks the asset digest before serving it. The run above used Edge 159.0.4402.72 (Chromium 159) with htmx 2.0.11, Playwright 1.59.1 and Go 1.28rc1. Alongside the htmx behavior above, it uses separate browser contexts for personalized gzip responses and counts exactly one `HX-Trigger` event per response. It also sends a raw gzip request through the proxy to verify compressed bytes and decoded HTML.

Follow the [HTMLeX browser instructions](../internal/fragmentprobe/README.md) for the multipart and streaming checks. The same Edge and Playwright versions ran HTMLeX 1.3.0 through Wire and a Go reverse proxy. In addition to the streaming and fallback cases above, separate contexts invoke the same private URL with different identities and assert gzip-decoded fragments stay scoped to each context and each registered response signal fires once.

See the [v1 browser checks](v1.md#html-fragment-clients) for the evidence required before advertising support.
