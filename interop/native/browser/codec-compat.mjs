import assert from "node:assert/strict";
import { readFileSync } from "node:fs";

// The same JSON.stringify/parse operations used by a browser encode/decode
// the shared Go feed shapes. stdin is encoded by Go; stdout contains requests
// encoded by JavaScript for Go to decode.
const input = JSON.parse(readFileSync(0, "utf8"));
assert.equal(input.feedResponse.posts[0].id, "p-7");
assert.equal(input.feedResponse.posts[0].body, "from Go to browser");
assert.equal(input.liveEvent.kind, "created");
assert.equal(input.liveEvent.post.author, "Lin");

process.stdout.write(JSON.stringify({
  feedRequestJson: JSON.stringify({ limit: input.feedResponse.posts.length }),
  liveRequestJson: JSON.stringify({ topic: "browser-created" }),
}));
