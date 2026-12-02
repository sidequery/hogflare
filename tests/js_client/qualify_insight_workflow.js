// Run after verify_deployment_local.py has captured its synthetic session.
const { chromium } = require("playwright");
const assert = require("node:assert/strict");
const path = require("node:path");
const qualifySavedAnalysis = require("./qualify_saved_analysis");

async function qualify() {
  const host = process.env.HOGFLARE_HOST;
  const run = process.env.HOGFLARE_CANARY_RUN_ID;
  const password = process.env.HOGFLARE_REVIEWER_PASSWORD;
  if (!host || !run || !password) throw new Error("Missing canary host, run ID or reviewer credential.");
  const expectedAnchor = Number(process.env.HOGFLARE_CANARY_ANCHOR_MS || 1000);
  const directory = process.env.HOGFLARE_SCREENSHOT_DIR;
  const eventName = "Hogflare qualification event";
  const title = "Qualification · Activation";
  const browser = await chromium.launch({ headless: true });
  try {
    const page = await browser.newPage({
      viewport: { width: 1440, height: 960 },
      httpCredentials: { username: "reviewer", password, origin: new URL(host).origin },
    });
    page.setDefaultTimeout(30000);
    await page.goto(new URL("/analytics", host).href);
    await page.getByRole("button", { name: "All events · Total events" }).click();
    const editor = page.getByRole("dialog", { name: "Edit insight" });
    await editor.getByLabel("Event", { exact: true }).fill(eventName);
    await editor.locator('option[value="Hogflare qualification event"]').waitFor({ state: "attached" });
    await editor.getByLabel("Measure").selectOption("events.unique_users");
    await editor.getByLabel("Filter by event property").fill("synthetic");
    await editor.getByLabel("Property equals").fill("true");
    await editor.getByLabel("Compare with the previous period").check();
    await editor.getByRole("button", { name: "Apply" }).click();
    const point = page.getByRole("button", { name: /Explore .*UTC · Users: 1\b/ });
    await point.waitFor();
    await page.getByRole("button", { name: "Save insight", exact: true }).click();
    await page.getByLabel("Insight name").fill(title);
    await page.getByRole("button", { name: "Save", exact: true }).click();
    await page.waitForURL("**/analytics?insight=*");
    const insightId = new URL(page.url()).searchParams.get("insight");
    await page.reload();
    await page.getByRole("button", { name: eventName + " · Unique people" }).waitFor();
    assert.equal(await page.locator("#activeTitle").innerText(), title);
    await point.waitFor();
    if (directory) {
      await page.locator(".chart-overview .is-pending").first().waitFor({ state: "hidden" });
      await page.screenshot({ path: path.join(directory, "final-analytics.jpg"), quality: 85 });
    }
    await point.click();
    await page.getByRole("link", { name: "hogflare-canary-" + run }).waitFor();
    const link = page.getByRole("link", { name: "View session · " + eventName });
    const target = new URL(await link.getAttribute("href"), host);
    assert.equal(target.searchParams.get("session_id"), run);
    assert.ok(Number.isFinite(Date.parse(target.searchParams.get("event_at"))));
    if (directory) {
      await page.screenshot({ path: path.join(directory, "final-contributors.jpg"), quality: 85 });
    }
    await link.click();
    await page.locator("#player iframe").waitFor({ state: "attached" });
    await page.waitForFunction(expected => {
      const params = new URLSearchParams(location.search);
      return Number(params.get("at_ms") || 0) === expected;
    }, expectedAnchor);
    assert.equal(new URL(page.url()).searchParams.get("session_id"), run);
    await page.goBack();
    await point.waitFor();
    assert.equal(new URL(page.url()).searchParams.get("insight"), insightId);
    const tileIds = [insightId];
    for (const [name, metric] of [["Event volume", "events.capture_events"], ["Unique people", "events.unique_users"]]) {
      const response = await page.request.post(new URL("/analytics/api/insights", host).href, {data: {
        name, query: {event_name:eventName, metric, date_preset:"7d", granularity:"day"}
      }});
      assert.equal(response.status(), 201);
      tileIds.push((await response.json()).id);
    }
    await page.goto(new URL("/dashboards", host).href);
    await page.getByRole("button", { name: "New dashboard" }).click();
    await page.getByLabel("Dashboard name").fill("Qualification overview");
    for (const id of tileIds) {
      await page.getByLabel("Saved insight").selectOption(id);
      await page.getByRole("button", {name:"Add insight"}).click();
    }
    await page.getByRole("button", {name:"Move Event volume up"}).click();
    await page.getByRole("button", {name:"Save dashboard"}).click();
    await page.waitForURL("**/dashboards?id=*");
    const dashboardId = new URL(page.url()).searchParams.get("id");
    const utcDay = target.searchParams.get("event_at").slice(0,10);
    await page.getByLabel("From (UTC)").fill(utcDay);
    await page.getByLabel("Through (UTC)").fill(utcDay);
    await page.getByRole("button", {name:"Apply range"}).click();
    await page.reload();
    await page.getByRole("button", {name:"Explore contributors"}).nth(2).waitFor();
    assert.deepEqual(await page.locator("article h2").allTextContents(), ["Event volume",title,"Unique people"]);
    const tile = page.getByRole("article").filter({has:page.getByRole("heading", {name:title})});
    assert.equal(await tile.locator(".measure").innerText(), "1");
    await tile.getByRole("button", {name:"Explore contributors"}).click();
    const recording = page.getByRole("link", {name:"View session · "+eventName});
    const boardTarget = new URL(await recording.getAttribute("href"),host);
    assert.equal(boardTarget.searchParams.get("session_id"), run);
    assert.equal(boardTarget.searchParams.get("event_at"), target.searchParams.get("event_at"));
    await recording.click();
    await page.locator("#player iframe").waitFor({state:"attached"});
    await page.waitForFunction(expected => Number(new URLSearchParams(location.search).get("at_ms")) === expected, expectedAnchor);
    const funnel = await qualifySavedAnalysis(page, host, "Qualification funnel", "funnel", {
      steps:[{event:eventName},{event:"$pageview"}], window_hours:24, granularity:"day",
    });
    const retention = await qualifySavedAnalysis(page, host, "Qualification retention", "retention", {
      start_event:eventName, return_event:"$pageview", period:"week", horizon:4,
    });
    return { saved_insight: insightId, dashboard: dashboardId, ordered_tiles: 3, contributor: "matched", replay_anchor_ms: expectedAnchor, funnel, retention };
  } finally {
    await browser.close();
  }
}

qualify().then(result => console.log(JSON.stringify(result))).catch(error => {
  console.error(error.message);
  process.exitCode = 1;
});
