# Review a suggested feed edit

Run `go test -count=1 ./examples/draftreview` from the Wire root. The tests use a deterministic drafter and an in-memory publisher. They require no model credentials.

1. Create an editor on the UI owner and load its saved fields and server revision with `LoadSaved`.
2. Call `StartSuggestion` with an owner-scoped context, a drafter that respects cancellation, a validator and positive chunk and byte limits. The adapter counts the UTF-8 bytes of the preview and both final fields. The final candidate also uses one chunk.
3. Drain `Events` or cancel the run. Backpressure stops the producer while a preview is waiting. Call `Wait` on the UI owner to stage a completed candidate. A new run, manual edit or discard cancels the previous attempt. Never show preview text as an applicable edit.
4. If a preview transport is interrupted, cancel and discard that attempt. `RPCDrafter` uses Werks v1.15.1's `SingleAttempt` option, so it never retries the generator automatically. A later suggestion requires an explicit user action and is a new paid run. The native truncation test verifies the attempt count and unchanged draft; the console's Chromium test exercises the interrupted SSE outcome in Wasm.
5. Inspect `Suggestion` and call `ApplySuggestion` to group title and body edits in Werks command history. Undo and redo remain local. Only `ReviewCurrent` followed by a separately confirmed `Publish` can call the app publisher. A successful publish retires the local history.
6. `CompensateSaved` requires a new confirmation and the saved revision. It updates the server baseline and preserves local edits. A fresh review is required to publish again.

The publisher must enforce authorization, revision checks and durable idempotency. The example has no model transport or resumable network session. Reconnects must never automatically start another paid request.
