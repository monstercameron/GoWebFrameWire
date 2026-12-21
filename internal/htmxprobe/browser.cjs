const { chromium } = require(process.env.PLAYWRIGHT_MODULE || "playwright");
const assert = require("node:assert/strict");

async function run() {
  const url = process.argv[2];
  const browser = await chromium.launch({ executablePath: process.env.CHROMIUM_PATH, headless: true });
  try {
    const issues = [];
    for (const enabled of [true, false]) {
      const page = await browser.newPage({ javaScriptEnabled: enabled });
      page.setDefaultTimeout(6500);
      page.on("pageerror", error => issues.push(error.message));
      page.on("console", msg => {
        if (/content security policy/i.test(msg.text())) issues.push(msg.text());
      });
      await page.goto(url);
      const submit = async (text, status) => {
        await page.getByLabel("Post").fill(text);
        const response = page.waitForResponse(res => res.url() === url + "/posts");
        await page.getByRole("button", { name: "Publish" }).click();
        const result = await response;
        assert.equal(result.status(), status);
        assert.match(result.headers()["cache-control"], /no-store/);
        assert.match(result.headers().vary, /hx-request/i);
      };
      if (enabled) {
        assert.equal(await page.evaluate(() => window.htmx.version), "2.0.11");
        await submit("", 422);
        await page.getByRole("alert").getByText("Enter a post").waitFor();
        assert.equal(await page.locator("#posts li").count(), 0);
        await submit("Hello <first>", 200);
        await page.getByText("Hello <first>", { exact: true }).waitFor();
        assert.equal(await page.getByRole("status").textContent(), "1");
        await submit("no swap", 204);
        assert.deepEqual(await page.locator("#posts li").allTextContents(), ["Hello <first>"]);
        assert.equal(await page.locator("#count").count(), 1);
        await page.getByRole("link", { name: "Next" }).click();
        await page.getByText("Next page").waitFor();
        assert.equal(await page.evaluate(() => JSON.stringify(sessionStorage).includes("Hello")), false);
        const restore = page.waitForResponse(res => res.request().headers()["hx-history-restore-request"] === "true");
        await page.goBack();
        const document = await restore;
        assert.match(await document.text(), /^<!doctype html>/i);
        assert.match(document.headers()["cache-control"], /no-store/);
        await page.getByRole("button", { name: "Publish" }).waitFor();
        assert.equal(await page.locator("#posts li").count(), 0);
        const styledResponse = page.waitForResponse(res => res.url() === url + "/styled");
        await page.getByRole("link", { name: "Styled fragment" }).click();
        const styled = await styledResponse;
        assert.match(styled.headers().link, /<\/assets\/fragment\.css>; rel=preload; as=style/i);
        await page.getByText("styled fragment", { exact: true }).waitFor();
        const mountsBeforeReplace = await page.evaluate(() => window.probeMounts);
        const disposalsBeforeReplace = await page.evaluate(() => window.probeDisposals || 0);
        await page.getByRole("button", { name: "Replace owned subtree" }).click();
        await page.getByText("replacement", { exact: true }).waitFor();
        assert.equal(await page.locator("#outside").textContent(), "outside survives");
        assert.equal(await page.evaluate(() => window.probeMounts), mountsBeforeReplace);
        assert.equal(await page.evaluate(() => window.probeDisposals), disposalsBeforeReplace + 1);
      } else {
        await submit("", 422);
        await page.getByRole("alert").getByText("Enter a post").waitFor();
        await submit("Native", 303);
        await page.waitForURL(url + "/?posted=true");
        await page.getByRole("link", { name: "Next" }).click();
        await page.waitForURL(url + "/next");
        await page.getByText("Full page GET", { exact: true }).waitFor();
      }
      await page.close();
    }
    const alice = await browser.newContext();
    const bob = await browser.newContext();
    await alice.addCookies([{ name: "user", value: "alice", url }]);
    await bob.addCookies([{ name: "user", value: "bob", url }]);
    for (const [context, expected, forbidden] of [[alice, "alice", "bob"], [bob, "bob", "alice"]]) {
      const privatePage = await context.newPage();
      await privatePage.goto(url);
      await privatePage.evaluate(() => {
        window.profileEvents = 0;
        document.body.addEventListener("profile:loaded", () => window.profileEvents++);
        document.body.insertAdjacentHTML("beforeend", '<div id="private-target"></div>');
      });
      const responsePromise = privatePage.waitForResponse(res => res.url() === url + "/private");
      await privatePage.evaluate(() => window.htmx.ajax("GET", "/private", { target: "#private-target" }));
      const response = await responsePromise;
      assert.equal(response.status(), 200);
      assert.match(response.headers()["cache-control"], /private, no-store/i);
      assert.match(response.headers().vary, /cookie/i);
      await privatePage.getByText("personalized " + expected, { exact: true }).waitFor();
      const body = await privatePage.locator("#private-target").innerText();
      assert.match(body, new RegExp("personalized " + expected));
      assert.doesNotMatch(body, new RegExp("personalized " + forbidden));
      assert.equal(await privatePage.evaluate(() => window.profileEvents), 1, "response event fired more than once");
      await privatePage.close();
      await context.close();
    }
    assert.deepEqual(issues, []);
    console.log("Chromium", browser.version(), "htmx 2.0.11 and native form passed");
  } finally {
    await browser.close();
  }
}

run().catch(error => {
  console.error(error);
  process.exitCode = 1;
});
