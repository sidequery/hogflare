import assert from 'node:assert/strict';
import { chromium } from 'playwright';

const url = new URL('/replay', process.env.HOGFLARE_HOST);
url.searchParams.set('api_key', process.env.HOGFLARE_API_KEY);
url.searchParams.set('distinct_id', process.env.HOGFLARE_DISTINCT_ID);

const browser = await chromium.launch({ headless: true });
const password = process.env.HOGFLARE_REVIEWER_PASSWORD;
const context = await browser.newContext({
  viewport: { width: 1440, height: 900 },
  permissions: ['clipboard-read', 'clipboard-write'],
  httpCredentials: password ? { username: 'reviewer', password, origin: url.origin } : undefined,
});
const page = await context.newPage();
const errors = [];
page.on('pageerror', error => errors.push(error.message));
try {
  await page.goto(url.href);
  await page.locator('#results button').first().click({ timeout: 10000 });
  const recording = page.frameLocator('#player iframe');
  await recording.getByRole('heading', { name: 'Replay Ready' }).waitFor({ timeout: 10000 });
  const position = page.getByRole('slider', { name: 'Recording position' });
  await position.press('End');
  await recording.getByText('Late mutation marker', { exact: true }).waitFor({ timeout: 10000 });
  await page.getByRole('button', {name: 'Copy link'}).click();
  const shared = new URL(await page.evaluate(() => navigator.clipboard.readText()));
  assert.ok(shared.searchParams.get('session_id'));
  assert.ok(Number(shared.searchParams.get('at_ms')) > 0, 'link should include selected playhead');
  await page.goto(shared.href);
  await page.frameLocator('#player iframe').getByText('Late mutation marker', { exact: true }).waitFor({timeout: 10000});
  assert.deepEqual(errors, []);
} catch (error) {
  const state = await page.locator('#player').innerText();
  throw new Error(`Shipped replay at ${page.url()}: ${state}; browser errors: ${JSON.stringify(errors)}`, {cause: error});
} finally {
  await browser.close();
}
