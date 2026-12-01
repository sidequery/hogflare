import { createRequire } from 'module';
import { createServer } from 'node:http';
import path from 'path';
import { chromium } from 'playwright';

const require = createRequire(import.meta.url);

const apiHost = process.env.HOGFLARE_HOST;
if (!apiHost) {
  throw new Error('HOGFLARE_HOST must be provided');
}

const apiKey = process.env.HOGFLARE_API_KEY || 'phc_test_replay_key';
const distinctId = process.env.HOGFLARE_DISTINCT_ID || 'js-replay-user';
const posthogPackage = path.dirname(require.resolve('posthog-js/package.json'));
const posthogBundle = path.join(posthogPackage, 'dist', 'array.js');

const browser = await chromium.launch({ headless: true });
const context = await browser.newContext({
  viewport: { width: 900, height: 600 },
});
const page = await context.newPage();

const consoleMessages = [];
const requests = [];
page.on('console', (message) => {
  consoleMessages.push(`${message.type()}: ${message.text()}`);
});
page.on('pageerror', (error) => {
  consoleMessages.push(`pageerror: ${error.message}`);
});
page.on('request', (request) => {
  requests.push(`${request.method()} ${request.url()}`);
});
page.on('requestfailed', (request) => {
  requests.push(`FAILED ${request.method()} ${request.url()} ${request.failure()?.errorText || ''}`);
});

let replayStatus = null;
const replayResponse = new Promise((resolve) => {
  page.on('response', (response) => {
    if (response.url().includes('/s') && response.request().method() === 'POST') {
      replayStatus = response.status();
      resolve(response.status());
    }
  });
});

// The customer's website and the Worker normally have different origins.
const customerSite = createServer((_request, response) => {
  response.writeHead(200, { 'Content-Type': 'text/html' });
  response.end('<html></html>');
});
await new Promise(resolve => customerSite.listen(0, '127.0.0.1', resolve));
customerSite.unref();
await page.goto(`http://127.0.0.1:${customerSite.address().port}/`);
await page.setContent(`
  <!doctype html>
  <html>
    <head>
      <title>Hogflare replay verification</title>
      <style>
        body { font-family: system-ui, sans-serif; margin: 32px; }
        main { width: 480px; border: 1px solid #ccd0d5; padding: 24px; }
        button { margin-top: 16px; padding: 8px 12px; }
      </style>
    </head>
    <body>
      <main id="app">
        <h1>Replay Ready</h1>
        <label>
          Name
          <input id="name" value="Initial value" />
        </label>
        <button id="record-button">Record interaction</button>
        <p id="status">Waiting for interaction</p>
      </main>
      <script>
        document.getElementById('record-button').addEventListener('click', () => {
          document.getElementById('status').textContent = 'Clicked and recorded';
          document.body.dataset.replayState = 'clicked';
        });
      </script>
    </body>
  </html>
`);
await page.addScriptTag({ path: posthogBundle });

await page.evaluate(
  ({ apiHost, apiKey, distinctId }) =>
    new Promise((resolve) => {
      window.posthog.init(apiKey, {
        api_host: apiHost,
        capture_pageview: false,
        autocapture: false,
        request_batching: false,
        disable_session_recording: false,
        disable_surveys: true,
        opt_out_useragent_filter: true,
        before_send: (event) => event,
        bootstrap: {
          distinctID: distinctId,
          isIdentifiedID: true,
        },
        loaded: () => resolve(true),
        on_request_error: (error) => {
          console.error('PostHog request error', error);
        },
      });
    }),
  { apiHost, apiKey, distinctId },
);


await page.waitForFunction(
  () => window.posthog?.sessionRecording && ['active', 'buffering'].includes(window.posthog.sessionRecording.status),
  null,
  { timeout: 15000 },
).catch(async error => {
  const recording = await page.evaluate(() => ({
    status: window.posthog?.sessionRecording?.status,
    instance: Boolean(window.posthog?.__loaded),
    config: window.posthog?.config?.api_host,
  }));
  throw new Error(`Recorder failed to start: ${JSON.stringify({recording, requests, consoleMessages})}`, { cause: error });
});

await page.fill('#name', 'Replay input value');
await page.click('#record-button');
await page.evaluate(() => {
  const el = document.createElement('div');
  el.id = 'late-mutation';
  el.textContent = 'Late mutation marker';
  document.getElementById('app').appendChild(el);
});
// Leave a recorded interaction after the marker. Seeking exactly to the last
// timestamp should also reproduce the DOM state before the recording ended.
await page.waitForTimeout(250);
const finalUpload = page.waitForResponse(response =>
  new URL(response.url()).pathname.replace(/\/$/, '') === '/s' && response.request().method() === 'POST',
  {timeout: 15000});
await page.click('#name');
await finalUpload;
const status = await Promise.race([
  replayResponse,
  page.waitForTimeout(15000).then(() => null),
]);

await browser.close();
customerSite.close();

if (status === null || replayStatus === null || replayStatus >= 400) {
  throw new Error(
    `Replay upload did not complete. status=${replayStatus}, requests=${JSON.stringify(requests)}, console=${JSON.stringify(consoleMessages)}`,
  );
}

console.log(
  JSON.stringify({
    replayStatus,
    requests,
    consoleMessages,
  }),
);
