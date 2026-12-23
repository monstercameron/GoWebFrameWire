const assert = require("node:assert/strict");
const { chromium } = require(process.env.PLAYWRIGHT_MODULE || "playwright");

async function signIn(context, baseURL) {
  const response = await context.request.post(new URL("/_feed/session", baseURL).href, {
    form: { token: process.env.FEED_TOKEN },
  });
  assert.equal(response.status(), 204, "session exchange should authorize the browser");
}

async function run() {
  const [instanceA, instanceB] = process.argv.slice(2);
  assert.ok(instanceA && instanceB, "expected instance A and B base URLs");
  const browser = await chromium.launch({ headless: true });
  try {
    const serverRendered = await browser.newContext({ javaScriptEnabled: false });
    const denied = await serverRendered.request.get(instanceA);
    assert.equal(denied.status(), 401, "anonymous page request should be denied");
    await signIn(serverRendered, instanceA);
    const staticPage = await serverRendered.newPage();
    await staticPage.goto(instanceA, { waitUntil: "domcontentloaded" });
    await staticPage.getByText("native post on A", { exact: true }).first().waitFor();
    await serverRendered.close();

    const context = await browser.newContext();
    await signIn(context, instanceA);
    const page = await context.newPage();
    const pageErrors = [];
    page.on("pageerror", error => pageErrors.push(error.message));
    await page.goto(instanceA, { waitUntil: "domcontentloaded" });
    await page.getByText("native post on A", { exact: true }).first().waitFor();
    await page.getByLabel("Post", { exact: true }).fill("browser post on A");
    await page.getByRole("button", { name: "Publish", exact: true }).click();
    await page.getByText("browser post on A", { exact: true }).first().waitFor();
    await page.goto(instanceB, { waitUntil: "domcontentloaded" });
    await page.getByText("browser post on A", { exact: true }).first().waitFor();
    assert.deepEqual(pageErrors, []);
    console.log("Chromium passed SSR, Wasm hydration, authenticated form submission, and cross-instance feed read");
  } finally {
    await browser.close();
  }
}

run().catch(error => {
  console.error(error);
  process.exitCode = 1;
});
