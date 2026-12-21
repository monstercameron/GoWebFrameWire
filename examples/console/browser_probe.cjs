const assert = require("node:assert/strict");
const { chromium } = require(process.env.PLAYWRIGHT_MODULE || "playwright");

async function run() {
  const browser = await chromium.launch(process.env.CHROMIUM_PATH ? { executablePath: process.env.CHROMIUM_PATH } : {});
  try {
    const page = await browser.newPage();
    page.setDefaultTimeout(12000);
    const errors = [];
    page.on("pageerror", e => errors.push(e.message));
    const messages = new Set();
    page.on("console", msg => {
      if (messages.size < 5 && !messages.has(msg.text())) console.log(msg.type(), msg.text());
      messages.add(msg.text());
    });
    page.on("dialog", async dialog => {
      errors.push("unexpected dialog");
      await dialog.dismiss();
    });
    await page.addInitScript(() => {
      window.violations = [];
      document.addEventListener("securitypolicyviolation", e => window.violations.push(e.effectiveDirective));
    });
    await page.goto(process.argv[2]);
    const status = page.getByRole("region", { name: "Operator dashboard" });
    await status.getByText("feed-a", { exact: true }).waitFor();
    await status.getByText("Ready", { exact: true }).waitFor();
    await page.getByRole("region", { name: "Draft stream status" }).getByText("Draft unchanged after interrupted preview: first chunk", { exact: true }).waitFor();
    const editor = page.getByRole("region", { name: "Draft suggestion review" });
    const click = name => editor.getByRole("button", { name, exact: true }).click();
    await click("Apply suggestion");
    await editor.getByText("Suggestion applied.").waitFor();
    await editor.getByText("Reviewed title", { exact: true }).waitFor();
    await editor.getByText("<img src=x onerror=alert(1)>", { exact: true }).waitFor();
    assert.equal(await editor.locator("img").count(), 0);
    await click("Undo");
    await editor.getByText("Original title", { exact: true }).waitFor();
    await click("Redo");
    await editor.getByText("Reviewed title", { exact: true }).waitFor();
    const response = await page.request.post(new URL("/revoke", process.argv[2]).href);
    assert.equal(response.status(), 204);
    await status.getByText("Status is currently unavailable.").waitFor();
    assert.equal(await page.getByText("feed-a", { exact: true }).count(), 0);
    assert.deepEqual(await page.evaluate(() => Array.from(new Set(window.violations))), []);
    assert.deepEqual(errors, []);
    console.log("Chromium", browser.version(), "passed interrupted draft stream, live revocation, escaped diff, apply, undo, redo and CSP checks");
  } finally {
    await browser.close();
  }
}
run().catch(e => { console.error(e); process.exitCode = 1; });
