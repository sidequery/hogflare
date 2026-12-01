const assert = require("node:assert/strict");
const { chromium } = require("playwright");

const app = process.argv[2];
const browser = await chromium.launch({headless: true});
try {
  const context = await browser.newContext({
    permissions: ["clipboard-read", "clipboard-write"],
    viewport: {width: 1280, height: 720},
  });
  const page = await context.newPage();
  const errors = [];
  page.on("pageerror", error => errors.push(error.message));
  page.setDefaultTimeout(8000);
  await page.goto(app + "/replay");
  await page.waitForFunction(() => document.querySelector(".workspace-brand img")?.naturalWidth > 0);
  const row = page.locator("#results").getByRole("button", {name: /replay-user/});
  await row.waitFor();
  assert.equal(await page.locator("#advancedReplayFilters").getAttribute("open"), null);
  const bounds = await row.boundingBox();
  assert.ok(bounds.y + bounds.height <= 720, "queue must be visible before scrolling");
  await row.click();
  const checkout = page.getByRole("button", {name: /00:04 Checkout Started/});
  await checkout.click();
  await page.waitForURL(url => url.searchParams.get("at_ms") === "4000");
  await page.locator('#activity [aria-current="time"]').filter({hasText: "Checkout Started"}).waitFor();
  for (const toggle of ["#toggleRail", "#toggleInspector"]) {
    await page.locator(toggle).click();
    assert.equal(await page.locator(toggle).getAttribute("aria-expanded"), "false");
    await page.locator(toggle).click();
    assert.equal(await page.locator(toggle).getAttribute("aria-expanded"), "true");
  }
  if (process.env.HOGFLARE_REPLAY_SCREENSHOT) {
    await page.screenshot({path: process.env.HOGFLARE_REPLAY_SCREENSHOT});
  }
  await page.getByRole("button", {name: "Copy link"}).click();
  const link = await page.evaluate(() => navigator.clipboard.readText());
  assert.equal(new URL(link).searchParams.get("session_id"), "demo-session-1");
  assert.equal(new URL(link).searchParams.get("at_ms"), "4000");
  await page.goto(link);
  const position = page.getByRole("slider", {name: "Recording position"});
  await page.waitForFunction(() => document.querySelector(".rr-progress")?.getAttribute("aria-valuenow") === "4000");
  await position.press("Home");
  await page.getByRole("button", {name: "Play recording"}).press("Enter");
  await page.waitForFunction(() => Number(document.querySelector(".rr-progress")?.getAttribute("aria-valuenow")) > 500);
  await page.getByRole("button", {name: "Pause recording"}).press("Enter");
  await page.getByRole("button", {name: "Copy link"}).click();
  const playbackLink = await page.evaluate(() => navigator.clipboard.readText());
  assert.ok(Number(new URL(playbackLink).searchParams.get("at_ms")) > 500, "sharing uses the live playhead");
  await page.getByRole("button", {name: "Funnel", exact: true}).click();
  const first = page.getByLabel("Funnel step 1");
  await first.fill("Viewed");
  await page.locator('#replayEventNames option[value="Viewed Pricing"]').waitFor({state: "attached"});
  await first.fill("Viewed Pricing");
  await first.press("Tab");
  const second = page.getByLabel("Funnel step 2");
  await second.fill("Checkout Started");
  await second.press("Tab");
  await page.getByRole("button", {name:"1 dropped at Checkout Started"}).click();
  await page.waitForURL(url => url.searchParams.get("cohort") === "dropped" && url.searchParams.get("step") === "2");
  const dropoff = page.locator("#results").getByRole("button", {name:/stuck-user/});
  await dropoff.click();
  await page.getByText("No recording", {exact:true}).waitFor();
  const evidence = page.locator("#activity");
  assert.match(await evidence.innerText(), /Viewed Pricing/);
  assert.match(await evidence.innerText(), /Checkout Started/);
  await first.fill("Paging entrant");
  await first.press("Tab");
  const pages = page.getByRole("navigation", {name: "Funnel result pages"});
  const firstScope = page.getByText("Counts for this page · 100 complete entrant sessions", {exact:true});
  const lastScope = page.getByText("Counts for this page · 5 complete entrant sessions", {exact:true});
  await firstScope.waitFor();
  const asOf = new URL(page.url()).searchParams.get("session_as_of");
  assert.ok(asOf);
  assert.equal(await pages.getByRole("button", {name:"Previous page"}).isDisabled(), true);
  await pages.getByRole("button", {name:"Next page"}).click();
  await lastScope.waitFor();
  const lastPage = page.url();
  assert.equal(new URL(lastPage).searchParams.get("session_offset"), "100");
  assert.equal(new URL(lastPage).searchParams.get("session_as_of"), asOf);
  assert.equal(await pages.getByRole("button", {name:"Next page"}).isDisabled(), true);
  await page.getByRole("button", {name:"5 dropped at Checkout Started"}).click();
  await lastScope.waitFor();
  assert.equal(new URL(page.url()).searchParams.get("session_as_of"), asOf);
  assert.equal(await page.locator("#results button").count(), 5);
  await pages.getByRole("button", {name:"Previous page"}).click();
  await firstScope.waitFor();
  assert.equal(new URL(page.url()).searchParams.get("session_as_of"), asOf);
  assert.equal(new URL(page.url()).searchParams.get("cohort"), "dropped");
  await page.goto(lastPage);
  await lastScope.waitFor();
  assert.equal(await pages.getByRole("button", {name:"First page"}).isEnabled(), true);
  await page.getByRole("button", {name:"5 dropped at Checkout Started"}).click();
  await lastScope.waitFor();
  await page.locator("#advancedReplayFilters summary").click();
  await page.getByLabel("Distinct ID", {exact:true}).fill("paged-user-102");
  await page.getByRole("button", {name:"Search", exact:true}).click();
  await page.getByRole("button", {name:"1 reached at Paging entrant"}).waitFor();
  assert.equal(await pages.count(), 0);
  const narrowed = new URL(page.url()).searchParams;
  assert.ok(narrowed.get("session_as_of"));
  assert.notEqual(narrowed.get("session_as_of"), asOf);
  assert.equal(narrowed.has("session_offset"), false);
  assert.equal(narrowed.has("cohort"), false);
  await page.setViewportSize({width: 390, height: 844});
  await page.goto(link);
  await page.getByRole("slider", {name: "Recording position"}).waitFor();
  assert.ok(await page.evaluate(() => document.documentElement.scrollWidth <= window.innerWidth));
  const playerBounds = await page.getByRole("slider", {name: "Recording position"}).boundingBox();
  assert.ok(playerBounds.y + playerBounds.height <= 844, "mobile playback must be visible before scrolling");
  if (process.env.HOGFLARE_REPLAY_MOBILE_SCREENSHOT) {
    await page.screenshot({path: process.env.HOGFLARE_REPLAY_MOBILE_SCREENSHOT});
  }
  assert.deepEqual(errors, []);
} finally {
  await browser.close();
}
