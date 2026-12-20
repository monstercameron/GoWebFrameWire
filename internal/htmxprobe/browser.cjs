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
      } else {
        await submit("Native", 303);
        await page.waitForURL(url + "/?posted=true");
      }
      await page.close();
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
