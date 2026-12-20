import { pathToFileURL } from 'node:url';
import path from 'node:path';

const htmlexRoot = process.env.HTMLEX_ROOT;
const baseURL = process.env.FRAGMENTPROBE_URL;
if (!htmlexRoot || !baseURL) throw new Error('HTMLEX_ROOT and FRAGMENTPROBE_URL are required');

const { chromium } = await import(pathToFileURL(path.join(htmlexRoot, 'node_modules', 'playwright', 'index.mjs')));
const launchOptions = { headless: true };
if (process.env.PLAYWRIGHT_CHROMIUM_EXECUTABLE) {
  launchOptions.executablePath = process.env.PLAYWRIGHT_CHROMIUM_EXECUTABLE;
}
const browser = await chromium.launch(launchOptions);
try {
  const page = await browser.newPage();
  const pageErrors = [];
  page.on('pageerror', error => pageErrors.push(error.message));
  page.setDefaultTimeout(6000);
  page.on('console', msg => {
    if (/content security policy/i.test(msg.text())) pageErrors.push(msg.text());
  });
  await page.goto(baseURL, { waitUntil: 'networkidle' });
  async function submit(text, status) {
    await page.getByLabel('Post').fill(text);
    const response = page.waitForResponse(res => res.url() === baseURL + '/posts');
    await page.getByRole('button', { name: 'Publish' }).click();
    const res = await response;
    if (res.status() !== status || !/no-store/.test(res.headers()['cache-control'])) {
      throw new Error('unexpected form response ' + res.status());
    }
  }
  await submit('', 422);
  await page.getByRole('alert').getByText('Enter a post').waitFor();
  if (await page.locator('#posts li').count()) throw new Error('validation appended a row');
  await submit('Hello <first>', 200);
  await page.getByText('Hello <first>', { exact: true }).waitFor();
  await page.locator('#stream').click();

  await page.waitForFunction(() => document.querySelector('#feed')?.textContent === 'first');
  const acknowledged = await page.evaluate(async () => {
    const response = await fetch('/ack', { method: 'POST' });
    return response.status;
  });
  if (acknowledged !== 204) throw new Error(`first-fragment acknowledgement status was ${acknowledged}`);

  await page.waitForFunction(() => document.querySelector('#feed')?.textContent === 'firstsecond');
  await page.evaluate(() => document.querySelector('#stream').remove());
  await page.waitForFunction(() => !document.querySelector('#stream'));
  if (pageErrors.length !== 0) throw new Error(`browser page errors: ${pageErrors.join('; ')}`);
  await page.close();
  process.stdout.write(`HTMLeX 1.3.0; Chromium ${browser.version()}: 422 and multipart submitter passed; first fragment visible before ack; second appended in order; page closed with stream pending.\n`);
} finally {
  await browser.close();
}
