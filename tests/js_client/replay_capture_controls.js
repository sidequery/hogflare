import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { chromium } from "playwright";
import { serveReplayWarehouse } from "../../scripts/replay_demo_warehouse.mjs";

// Run against the freshly built native binary. The fixture executes the
// reviewer's warehouse SQL against the rows received from the real SDK.
const binary = path.resolve(process.argv[2] || "target/debug/hogflare");
const directory = await mkdtemp(
  path.join(os.tmpdir(), "hogflare-replay-controls-"),
);
const project = "phc_controls";
const headers = {
  authorization: "Basic " + btoa("reviewer:regression"),
  "content-type": "application/json",
};
const rows = [];
let warehouse;
const fixture = Bun.serve({
  hostname: "127.0.0.1",
  port: 0,
  async fetch(req) {
    const route = new URL(req.url).pathname;
    if (route === "/events") {
      rows.push(...(await req.json()));
      return new Response("ok");
    }
    if (route === "/api/pay")
      return new Response("private response", {
        status: 503,
        headers: { "x-sensitive": "private response header" },
      });
    if (route === "/sql") {
      warehouse ??= serveReplayWarehouse(rows, 0);
      return fetch(warehouse.url, { method: "POST", body: await req.text() });
    }
    return new Response(
      "<html><body><button>Complete checkout</button></body></html>",
      { headers: { "content-type": "text/html" } },
    );
  },
});
const portReservation = Bun.listen({
  hostname: "127.0.0.1",
  port: 0,
  socket: { data() {} },
});
const port = portReservation.port;
portReservation.stop();
const apiHost = "http://127.0.0.1:" + port;
const env = {
  APP_ADDR: "127.0.0.1:" + port,
  POSTHOG_API_KEY: project,
  HOGFLARE_REVIEWER_PASSWORD: "regression",
  HOGFLARE_FLAGS_DIR: path.join(directory, "flags"),
  POSTHOG_SESSION_RECORDING_ENDPOINT: "/s/",
  HOGFLARE_FEATURE_FLAGS: JSON.stringify([
    { key: "checkout", rollout_percentage: 100 },
    { key: "checkout-off", rollout_percentage: 0 },
  ]),
  CLOUDFLARE_PIPELINE_ENDPOINT: new URL("/events", fixture.url).href,
  HOGFLARE_REPLAY_ACCOUNT_ID: "test",
  HOGFLARE_REPLAY_BUCKET: "test",
  HOGFLARE_REPLAY_R2_SQL_TOKEN: "test",
  HOGFLARE_REPLAY_R2_SQL_ENDPOINT: new URL("/sql", fixture.url).href,
};
let app;
let browser;
async function start() {
  app = Bun.spawn([binary], {
    cwd: directory,
    env,
    stderr: "inherit",
    stdout: "ignore",
  });
  for (let i = 0; i < 100; i++) {
    if (
      await fetch(apiHost + "/healthz")
        .then((r) => r.ok)
        .catch(() => false)
    )
      return;
    await Bun.sleep(50);
  }
  throw new Error("Hogflare did not start");
}
async function stop() {
  app?.kill();
  if (app) await app.exited;
}
const settingsUrl = apiHost + "/replay/api/capture-settings";
async function configure(settings, expected, expectedStatus = 200) {
  const res = await fetch(settingsUrl, {
    method: "PUT",
    headers,
    body: JSON.stringify({ expected_revision: expected, settings }),
  });
  assert.equal(res.status, expectedStatus, await res.text());
}
async function customer(route, expectedStatus, name) {
  const context = await browser.newContext();
  try {
    const page = await context.newPage();
    const uploads = [];
    const failures = [];
    page.on("requestfailed", (req) =>
      failures.push([req.url(), req.failure()?.errorText]),
    );
    page.on("console", (msg) => {
      if (msg.type() === "error") failures.push(msg.text());
    });
    page.on("request", (req) => {
      if (new URL(req.url()).pathname === "/s/") uploads.push(req.url());
    });
    // The SDK skips the literal hosts localhost and 127.0.0.1 for network
    // instrumentation. The fully qualified hostname still resolves on loopback.
    await page.goto("http://localhost.:" + fixture.port + route);
    await page.addScriptTag({
      path: require.resolve("posthog-js/dist/array.js"),
    });
    await page.evaluate(
      ({ apiHost, project, name }) => {
        window.posthog.init(project, {
          api_host: apiHost,
          capture_pageview: false,
          autocapture: false,
          disable_surveys: true,
          opt_out_useragent_filter: true,
          request_batching: false,
          bootstrap: { distinctID: name, isIdentifiedID: true },
        });
      },
      { apiHost, project, name },
    );
    await page
      .waitForFunction(
        (expected) =>
          window.posthog?.sessionRecording?.status === expected &&
          window.posthog.get_property("$session_recording_remote_config")
            ?.cache_timestamp &&
          window.posthog.getFeatureFlag("checkout") === true,
        expectedStatus,
        { timeout: 12000 },
      )
      .catch(async (error) => {
        throw new Error(
          name +
            " " +
            JSON.stringify(failures) +
            " " +
            JSON.stringify(
              await page.evaluate(() => ({
                status: window.posthog?.sessionRecording?.status,
                flags: window.posthog?.featureFlags?.getFlagVariants(),
                config: window.posthog?.get_property(
                  "$session_recording_remote_config",
                ),
              })),
            ),
          { cause: error },
        );
      });
    const id = await page.evaluate(() => window.posthog.get_session_id());
    await page.getByRole("button").click();
    await page.evaluate(async () => {
      console.warn("unwanted warning");
      console.error("Checkout payment failed");
      await fetch("/api/pay?private_query=secret", {
        method: "POST",
        headers: { "x-sensitive": "private request header" },
        body: "private request payload",
      });
      await fetch("/successful");
    });
    if (expectedStatus === "sampled" || expectedStatus === "active") {
      await page.waitForResponse(
        (r) => new URL(r.url()).pathname === "/s/" && r.ok(),
        { timeout: 12000 },
      );
    } else {
      await page.waitForTimeout(2300);
      assert.equal(uploads.length, 0, name);
    }
    return id;
  } finally {
    await context.close();
  }
}

try {
  await start();
  assert.equal((await fetch(settingsUrl)).status, 401);
  const defaults = await (await fetch(settingsUrl, { headers })).json();
  assert.deepEqual(defaults.settings, {
    console_errors: false,
    failed_requests: false,
    rule: null,
  });
  const settings = {
    console_errors: true,
    failed_requests: true,
    rule: { path: "/checkout", flag: "checkout", sample_percent: 100 },
  };
  await configure(settings, 0);
  await configure(settings, 0, 409);
  await stop();
  await start();
  assert.deepEqual(
    (await (await fetch(settingsUrl, { headers })).json()).settings,
    settings,
  );
  browser = await chromium.launch();
  await customer("/catalog?next=/checkout", "buffering", "wrong-path");
  await configure(
    { ...settings, rule: { ...settings.rule, flag: "checkout-off" } },
    1,
  );
  await customer("/checkout", "buffering", "wrong-flag");
  await configure(
    { ...settings, rule: { ...settings.rule, sample_percent: 0 } },
    2,
  );
  await customer("/checkout", "disabled", "sampled-out");
  await configure(settings, 3);
  const id = await customer("/checkout/pay", "sampled", "recorded");
  const snapshotRows = rows.filter((row) => row.event === "$snapshot_items");
  assert.ok(snapshotRows.length);
  const data = snapshotRows.flatMap((row) => row.properties.$snapshot_items);
  const markers = data.filter((item) =>
    item.data?.tag?.startsWith("hogflare/"),
  );
  assert.ok(
    markers.some((m) => m.data.payload.message === "Checkout payment failed"),
  );
  const payment = markers.find((m) => m.data.payload.path === "/api/pay");
  assert.equal(payment?.data.payload.status, 503);
  assert.equal(payment.data.payload.method, "POST");
  assert.ok(Number.isInteger(payment.data.payload.duration_ms));
  assert.doesNotMatch(
    JSON.stringify(data),
    /private_query|private request header|private response header|private request payload|private response|unwanted warning/,
  );
  const operator = await browser.newContext({
    httpCredentials: { username: "reviewer", password: "regression" },
    viewport: { width: 1440, height: 900 },
  });
  const page = await operator.newPage();
  await page.goto(apiHost + "/replay?session_id=" + id);
  const row = page.getByRole("button", { name: /POST \/api\/pay/ });
  await row.click({ timeout: 12000 });
  const offset = Number(await row.getAttribute("data-offset"));
  assert.ok(offset > 0);
  assert.equal(Number(new URL(page.url()).searchParams.get("at_ms")), offset);
  const controlPanel = page.locator("#captureSettings");
  await controlPanel.locator("summary").click();
  await page.waitForFunction(
    () =>
      document.querySelector("#captureSettingsForm [name=flag]").value ===
      "checkout",
  );
  await controlPanel.getByLabel("Console errors").uncheck();
  await controlPanel.getByRole("button", { name: "Save settings" }).click();
  await controlPanel.getByText("Capture settings saved.").waitFor();
  assert.equal(
    (await (await fetch(settingsUrl, { headers })).json()).settings
      .console_errors,
    false,
  );
  console.log(
    "Verified durable capture settings, official SDK rule and sampling, normalized diagnostics, and synchronized replay seeking.",
  );
} finally {
  await browser?.close();
  await stop();
  warehouse?.stop(true);
  fixture.stop(true);
  await rm(directory, { recursive: true, force: true });
}
