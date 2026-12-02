const { chromium } = require("playwright");
const assert = require("node:assert/strict");

async function verify() {
  const browser = await chromium.launch({headless: true});
  try {
    const host = process.env.HOGFLARE_HOST;
    const page = await browser.newPage({baseURL: host, httpCredentials: {
      username: "reviewer", password: process.env.HOGFLARE_REVIEWER_PASSWORD, origin: host,
    }});
    const name = "Opened without purchasing";
    if (process.argv[2] === "create") {
      const saved = await page.request.post("/analytics/api/insights", {data: {name: "Checkout funnel", query: {
        kind: "funnel", definition: JSON.stringify({steps: [{event: "opened"}, {event: "never completed"}]}),
        date_from: "2025-05-01", date_to: "2025-05-03",
      }}});
      assert.equal(saved.status(), 201, await saved.text());
      await page.goto((await saved.json()).url);
      await page.getByRole("button", {name: "1 dropped before never completed, step 2"}).click();
      await page.getByLabel("Cohort name").fill(name);
      await page.getByRole("button", {name: "Save cohort"}).click();
      const retention = page.getByRole("link", {name: "Use in retention"});
      await retention.waitFor();
      const replay = await page.getByRole("link", {name: "View recordings"}).getAttribute("href");
      await retention.click();
      const cohort = new URL(page.url()).searchParams.get("cohort_id");
      assert.ok(cohort);
      await page.getByLabel("Saved cohort").locator("option", {hasText: name}).waitFor({state:"attached"});
      assert.equal(await page.getByLabel("Saved cohort").inputValue(), cohort);
      await page.getByLabel("Start event", {exact: true}).fill("$pageview");
      await page.getByLabel("Return event", {exact: true}).fill("$autocapture");
      await page.locator("#range").selectOption("custom");
      await page.getByLabel("From (UTC)").fill("2025-01-01T00:00");
      await page.getByLabel("Until (UTC, exclusive)").fill("2025-01-06T00:00");
      await page.getByRole("button", {name: "Run analysis"}).click();
      await page.getByText("1 person started", {exact: true}).waitFor();
      await page.getByRole("button", {name: "Save insight", exact: true}).click();
      await page.getByLabel("Insight name").fill("Retention for checkout drop-offs");
      await page.getByRole("button", {name: "Save", exact: true}).click();
      await page.waitForURL("**/analytics/retention?insight=*");
      await page.getByText("1 person started", {exact: true}).waitFor();
      const id = new URL(page.url()).searchParams.get("insight");
      const grant = await page.request.post("/analytics/api/insights/" + id + "/access");
      assert.equal(grant.status(), 201);
      const {token} = await grant.json();
      const callable = await fetch(new URL("/api/insights/" + id + "/results", host),
        {headers: {Authorization: "Bearer " + token}});
      assert.equal(callable.status, 200);
      const {result} = await callable.json();
      assert.equal(result.definition.cohort_id, cohort);
      assert.equal(result.groups[0].cohort_size, 1);
      await page.goto(replay);
    } else {
      await page.goto("/replay");
      await page.getByRole("button", {name: "Cohort recordings"}).click();
      await page.getByLabel("Saved cohort").selectOption({label: name});
    }
    const dialog = page.getByRole("dialog", {name: "Cohort recordings"});
    const link = dialog.getByRole("link", {name: /^overnight ·/});
    await link.waitFor();
    assert.equal(new URL(await link.getAttribute("href"), host).searchParams.get("session_id"), "overnight");
    assert.equal(await dialog.getByRole("link").count(), 1);
    await link.click();
    await page.locator("#player iframe").waitFor({state: "attached"});
    await page.waitForFunction(() => new URLSearchParams(location.search).get("at_ms") === "1000");
    console.log("Cohort browser verification passed (" + process.argv[2] + ").");
  } finally {
    await browser.close();
  }
}

verify().catch(error => { console.error(error); process.exitCode = 1; });
