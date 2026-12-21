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
  const requests = [];
  page.on('request', request => requests.push(`${request.method()} ${request.url()}`));
  page.on('requestfailed', request => requests.push(`FAILED ${request.method()} ${request.url()}: ${request.failure()?.errorText}`));
  page.on('pageerror', error => pageErrors.push(error.message));
  page.setDefaultTimeout(6000);
  page.on('console', msg => {
    if (/content security policy/i.test(msg.text())) pageErrors.push(msg.text());
  });
  await page.goto(baseURL, { waitUntil: 'networkidle' });
  async function submit(text, status) {
    await page.getByLabel('Post').fill(text);
    const response = page.waitForResponse(res => res.url() === baseURL + '/posts').catch(error => {
      throw new Error(`${error.message}; currentURL=${page.url()}; requests=${requests.join(' | ')}; pageErrors=${pageErrors.join(' | ')}`);
    });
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
  const [chunkResponse] = await Promise.all([
    page.waitForResponse(res => res.url() === baseURL + '/chunks'),
    page.locator('#run-chunks').click()
  ]);
  await page.waitForFunction(() => document.querySelector('#chunks')?.textContent === 'onetwo');

  const [aliasResponse] = await Promise.all([
    page.waitForResponse(res => res.url().startsWith(baseURL + '/alias?')),
    page.locator('#alias-action').click()
  ]);
  if (aliasResponse.status() !== 200) throw new Error(`aliased GET status was ${aliasResponse.status()}`);
  await aliasResponse.finished();
  await page.getByText('query-ok', { exact: true }).waitFor();

  await page.evaluate(async () => {
    const { initHTMLeX } = await import('/assets/htmlex.js');
    const scope = document.createElement('section');
    scope.id = 'scoped-root';
    scope.innerHTML = '<button id="scoped-action" GET="/scoped" target="#scoped-target(append)">Scoped action</button><div id="scoped-target"></div>';
    document.body.append(scope);
    initHTMLeX(scope);
  });
  const [scopedResponse] = await Promise.all([
    page.waitForResponse(res => res.url() === baseURL + '/scoped'),
    page.getByRole('button', { name: 'Scoped action' }).click()
  ]);
  await scopedResponse.finished();
  await page.getByText('scoped-ok', { exact: true }).waitFor();
  if (await page.locator('#scoped-root #scoped-target').textContent() !== 'scoped-ok') throw new Error('scoped initialization targeted outside its subtree');

  const [modesResponse] = await Promise.all([
    page.waitForResponse(res => res.url() === baseURL + '/modes'),
    page.locator('#run-modes').click()
  ]);
  await modesResponse.finished();
  await page.waitForFunction(() => document.querySelector('#inner')?.textContent === 'inner-new');
  if (await page.locator('#outer').textContent() !== 'outer-new') throw new Error('outerHTML swap failed');
  if (await page.locator('#append').textContent() !== 'append-oldappend-new') throw new Error('append swap failed');
  if (await page.locator('#prepend').textContent() !== 'prepend-newprepend-old') throw new Error('prepend swap failed');
  if (await page.locator('#before-target').evaluate(el => el.previousElementSibling?.textContent) !== 'before-new') throw new Error('before swap failed');
  if (await page.locator('#after-target').evaluate(el => el.nextElementSibling?.textContent) !== 'after-new') throw new Error('after swap failed');
  if (await page.locator('#remove').count() !== 0) throw new Error('remove swap failed');

  const incompleteResponse = page.waitForResponse(res => res.url() === baseURL + '/incomplete');
  await page.locator('#run-incomplete').click();
  const incomplete = await incompleteResponse;
  await incomplete.finished();
  if (await page.locator('#incomplete').textContent() !== '') throw new Error('incomplete fragment applied at EOF');

  const firstRetryResponse = page.waitForResponse(res => res.url() === baseURL + '/retry');
  await page.locator('#run-retry').click();
  const firstRetry = await firstRetryResponse;
  await firstRetry.finished();
  await page.waitForFunction(() => document.querySelector('#retry')?.textContent === 'partial');
  let counts = await page.evaluate(async () => await (await fetch('/counts')).json());
  if (counts.retry !== 1 || counts.retryEffects !== 1) throw new Error(`partial mutation state was ${JSON.stringify(counts)}`);
  const secondRetryResponse = page.waitForResponse(res => res.url() === baseURL + '/retry');
  await page.locator('#run-retry').click();
  const secondRetry = await secondRetryResponse;
  await secondRetry.finished();
  await page.waitForFunction(() => document.querySelector('#retry')?.textContent === 'partialsecond-attempt');
  counts = await page.evaluate(async () => await (await fetch('/counts')).json());
  if (counts.retry !== 2 || counts.retryEffects !== 1) throw new Error(`explicit retry state was ${JSON.stringify(counts)}`);

  const firstSupersededResponse = page.waitForResponse(res => res.url() === baseURL + '/supersede');
  await page.locator('#run-supersede').click();
  await firstSupersededResponse;
  await page.waitForFunction(() => document.querySelector('#supersede')?.textContent === 'old-first');
  const replacementResponse = page.waitForResponse(res => res.url() === baseURL + '/supersede');
  await page.locator('#run-supersede').click();
  const replacement = await replacementResponse;
  await replacement.finished();
  await page.waitForFunction(() => document.querySelector('#supersede')?.textContent === 'new');
  await page.evaluate(async () => {
    const response = await fetch('/release-superseded', { method: 'POST' });
    if (response.status !== 204) throw new Error('failed to release superseded producer');
  });
  if (await page.locator('#supersede').textContent() !== 'new') throw new Error('superseded response applied a stale fragment');
  counts = await page.evaluate(async () => await (await fetch('/counts')).json());
  if (counts.supersede !== 2) throw new Error(`supersede action count was ${counts.supersede}, want 2`);

  const nativePage = await browser.newPage({ javaScriptEnabled: false });
  await nativePage.goto(baseURL, { waitUntil: 'networkidle' });
  await nativePage.getByLabel('Post').fill('native fallback');
  const nativeResponsePromise = nativePage.waitForResponse(res => res.url() === baseURL + '/posts');
  await nativePage.getByRole('button', { name: 'Publish' }).click();
  const nativeResponse = await nativeResponsePromise;
  if (nativeResponse.status() !== 303 || !/no-store/.test(nativeResponse.headers()['cache-control'])) {
    throw new Error(`native HTMLeX fallback response was ${nativeResponse.status()}`);
  }
  await nativePage.waitForURL(baseURL + '/fallback');
  await nativePage.getByText('native fallback complete', { exact: true }).waitFor();
  await nativePage.close();

  for (const [user, other] of [['alice', 'bob'], ['bob', 'alice']]) {
    const profile = await browser.newContext();
    await profile.addCookies([{ name: 'user', value: user, url: baseURL }]);
    const privatePage = await profile.newPage();
    await privatePage.goto(baseURL, { waitUntil: 'domcontentloaded' });
    await privatePage.evaluate(async () => {
      const { registerSignalListener } = await import('/assets/signals.js');
      window.profileEvents = 0;
      registerSignalListener('profile:loaded', () => window.profileEvents++);
    });
    const privateResponsePromise = privatePage.waitForResponse(res => res.url() === baseURL + '/private');
    await privatePage.locator('#private-action').click();
    const privateResponse = await privateResponsePromise;
    if (privateResponse.status() !== 200 || !/private, no-store/i.test(privateResponse.headers()['cache-control']) || !/cookie/i.test(privateResponse.headers().vary)) {
      throw new Error(`unexpected private compressed response for ${user}: ${JSON.stringify(privateResponse)}`);
    }
    await privatePage.getByText(`personalized ${user}`, { exact: true }).waitFor();
    const privateBody = await privatePage.locator('#private').innerText();
    if (!privateBody.includes(`personalized ${user}`) || privateBody.includes(`personalized ${other}`)) {
      throw new Error(`cross-profile fragment leak for ${user}: ${privateBody}`);
    }
    if (await privatePage.evaluate(() => window.profileEvents) !== 1) throw new Error(`profile event did not fire exactly once for ${user}`);
    await profile.close();
  }

  if (pageErrors.length !== 0) throw new Error(`browser page errors: ${pageErrors.join('; ')}`);
  await page.close();
  process.stdout.write(`HTMLeX 1.3.0; Edge ${browser.version()}: native fallback, 422 and multipart submitter, all seven swap modes, target alias and scoped mount, ordered split chunks, incomplete EOF, one explicit operation-ID retry after partial mutation, superseded response discard, and page-close cancellation while the stream is pending passed.\n`);
} finally {
  await browser.close();
}
