// Run against a reviewer backed by validate_ai_activity.seed_activity's warehouse.
const assert = require("node:assert/strict");
const path = require("node:path");
const { chromium } = require("playwright");

async function run() {
  const baseURL = process.env.HOGFLARE_TEST_URL;
  assert.ok(baseURL, "Set HOGFLARE_TEST_URL to the seeded reviewer");
  const browser = await chromium.launch({ headless: true });
  try {
    const page = await browser.newPage({
      baseURL,
      httpCredentials: { username: "reviewer", password: process.env.HOGFLARE_REVIEWER_PASSWORD },
    });
    await page.goto("/ai-activity");
    const tool = page.getByRole("link", { name: "search_docs", exact: true });
    await tool.waitFor();
    assert.match(await tool.locator("xpath=ancestor::tr").innerText(), /2\s+1\s+290 ms/);
    await page.getByRole("button", { name: "AI models" }).click();
    const model = page.getByText("support-model", { exact: true });
    assert.match(await model.locator("xpath=ancestor::tr").innerText(), /250\s+12\s+\$0\.00123/);
    await page.getByRole("button", { name: "MCP tools" }).click();
    if (process.env.HOGFLARE_SCREENSHOT_DIR) {
      await page.screenshot({ path: path.join(process.env.HOGFLARE_SCREENSHOT_DIR, "ai-activity.png") });
    }
    await tool.click();
    await page.getByRole("cell", { name: "Support desk", exact: true }).waitFor();
    assert.equal(await page.getByRole("cell", { name: "Acme", exact: true }).count(), 0);
    await page.getByRole("link", { name: "Show all calls" }).click();
    await page.getByRole("cell", { name: "Acme", exact: true }).waitFor();
    await page.getByRole("link", { name: "Trace · support-trace" }).click();
    const step = page.getByRole("listitem").filter({ hasText: "search_docs" });
    assert.match(await step.innerText(), /Support desk · Failed · 100 ms/);
    assert.match(await step.getByRole("link", { name: "Replay" }).getAttribute("href"), /session_id=recorded&event_at=/);
    assert.match(await step.getByRole("link", { name: "member" }).getAttribute("href"), /mode=person&distinct_id=member/);
    assert.match(await page.getByRole("link", { name: "Error", exact: true }).getAttribute("href"), /issue=failed-call&occurrence=exception/);
    await page.setViewportSize({ width: 390, height: 844 });
    assert.ok(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth));
    if (process.env.HOGFLARE_SCREENSHOT_DIR) {
      await page.screenshot({ path: path.join(process.env.HOGFLARE_SCREENSHOT_DIR, "ai-trace-mobile.png") });
    }
    console.log("Verified tool and client drilldown, generation usage, trace evidence and mobile layout");
  } finally {
    await browser.close();
  }
}
run().catch(error => { console.error(error); process.exitCode = 1; });
