import {afterAll, beforeAll, expect, test} from "bun:test";
import {chromium} from "playwright";
import {fileURLToPath} from "node:url";

const plugin = fileURLToPath(new URL("../../src/product_funnels.js", import.meta.url));
let browser;
beforeAll(async () => { browser = await chromium.launch({headless: true}); });
afterAll(async () => { await browser?.close(); });

test("edit ordered funnel steps, exact property values and maturation settings on a narrow screen", async () => {
  const page = await browser.newPage({viewport: {width: 320, height: 740}});
  try {
    await page.setContent('<main id="editor"></main>');
    await page.addScriptTag({path: plugin});
    await page.evaluate(() => window.behavioralInsights.funnel.editor(document.querySelector("#editor")));
    expect(await page.evaluate(() => {
      try { window.behavioralInsights.funnel.read(document.querySelector("#editor")); }
      catch (error) { return error.message; }
    })).toBe("Enter an event for step 1.");
    await page.getByLabel("Step 1 event").fill("Pricing opened");
    await page.getByLabel("Step 2 event").fill("Upgrade clicked");
    await page.getByLabel("Property filter for step 2").click();
    await page.getByLabel("Step 2 property name").fill('offer/~."');
    await page.getByLabel("Step 2 property equals").fill(" Pro ");
    await page.getByRole("button", {name: "Add step"}).click();
    expect(await page.evaluate(() => document.activeElement.getAttribute("aria-label"))).toBe("Step 3 event");
    await page.getByLabel("Step 3 event").fill("Subscription started");
    await page.getByLabel("Remove step 1").click();
    await page.getByLabel("Conversion window (hours)").fill("36");
    await page.getByLabel("Trend interval").selectOption("week");
    await page.getByLabel("Break down by entry property").fill("plan");
    const saved = await page.evaluate(() => {
      const funnel = window.behavioralInsights.funnel;
      const editor = document.querySelector("#editor");
      const definition = funnel.read(editor);
      funnel.editor(editor, definition);
      return funnel.read(editor);
    });
    expect(saved).toEqual({
      steps: [{event: "Upgrade clicked", property_key: 'offer/~."', property_value: " Pro "}, {event: "Subscription started"}],
      window_hours: 36, granularity: "week", breakdown_property: "plan",
    });
    expect(await page.evaluate(() => document.documentElement.scrollWidth)).toBeLessThanOrEqual(320);
  } finally {
    await page.close();
  }
});

test("render the full funnel and dashboard tile, page contributors, and link only to available replays", async () => {
  const page = await browser.newPage({viewport: {width: 400, height: 850}});
  try {
    await page.setContent('<div id="result"></div><div id="tile"></div>');
    await page.addScriptTag({path: plugin});
    const asOf = "2025-07-04T05:00:00+00:00";
    await page.evaluate(asOf => {
      const steps = [{step: 1, event: "Pricing opened", reached: 105, dropped: 0},
        {step: 2, event: "Subscription started", reached: 103, dropped: 2}];
      const result = {as_of: asOf, window_hours: 24, granularity: "day", entered: 105, converted: 103,
        pending: 3, conversion_rate: 103 / 105, steps,
        breakdown_property: "plan", breakdown_total: 2,
        breakdowns: [{value: "missing", label: "(missing)", entered: 3, converted: 1, conversion_rate: 1 / 3, pending: 1,
          steps: [{...steps[0], reached: 3}, {...steps[1], reached: 1}]}],
        series: [{bucket: "2025-07-01", entered: 105, converted: 103, pending: 3, conversion_rate: 103 / 105},
          {bucket: "2025-07-02", entered: 0, converted: 0, pending: 0, conversion_rate: null}]};
      window.funnelCalls = [];
      const funnel = window.behavioralInsights.funnel;
      funnel.render(document.querySelector("#result"), result, {
        async contributors(args) {
          window.funnelCalls.push(args);
          const total = args.cohort === "dropped" ? 2 : 103;
          const contributors = Array.from({length: Math.min(total - args.offset, args.limit)}, (_, index) => {
            const person = args.offset + index;
            return {distinct_id: `person-${person}`, identity_id: `id-${person}`, event: args.cohort === "dropped" ? "Pricing opened" : "Subscription started",
              session_id: `session & ${person}`, created_at: "2025-07-01T23:59:00+00:00", replay_url: person === 0 ? "/replay" : null};
          });
          return {contributors, total, next_offset: args.offset + contributors.length < total ? args.offset + contributors.length : null};
        },
      });
      funnel.renderTile(document.querySelector("#tile"), result);
      window.funnelSummary = funnel.summary(result);
    }, asOf);
    expect(await page.locator(".pf-rate").innerText()).toBe("98.1%");
    expect(await page.evaluate(() => window.funnelSummary)).toBe("98.1% converted · 103 of 105 people · 3 still in progress");
    expect(await page.locator("#tile li").count()).toBe(2);
    expect(await page.locator("#tile li").last().innerText()).toContain("103");
    await page.getByRole("button", {name: "103 reached Subscription started, step 2"}).click();
    const dialog = page.getByRole("dialog", {name: "Funnel contributors"});
    const status = dialog.getByRole("status");
    await status.getByText("1–50 of 103 people").waitFor();
    expect(await dialog.getByRole("link", {name: "View session · Subscription started"}).count()).toBe(1);
    const replay = await dialog.getByRole("link", {name: "View session · Subscription started"}).getAttribute("href");
    expect(Object.fromEntries(new URL(replay, "http://example.test").searchParams)).toEqual({session_id: "session & 0", event_at: "2025-07-01T23:59:00+00:00"});
    expect(await dialog.getByRole("link", {name: "person-1", exact: true}).count()).toBe(1);
    await dialog.getByRole("button", {name: "Next page"}).click();
    await status.getByText("51–100 of 103 people").waitFor();
    await dialog.getByRole("button", {name: "Next page"}).click();
    await status.getByText("101–103 of 103 people").waitFor();
    expect(await dialog.getByRole("button", {name: "Next page"}).isEnabled()).toBe(false);
    await dialog.getByRole("button", {name: "Previous page"}).click();
    await status.getByText("51–100 of 103 people").waitFor();
    await dialog.getByRole("button", {name: "Close"}).click();
    await page.getByLabel("Filter by plan").selectOption("missing");
    await page.getByRole("button", {name: "2 dropped before Subscription started, step 2"}).click();
    await dialog.getByText("Dropped before Subscription started · (missing)").waitFor();
    await dialog.getByRole("button", {name: "Close"}).click();
    await page.getByText("View daily data").click();
    await page.getByRole("button", {name: "103 converted · 2025-07-01"}).click();
    await dialog.getByText("Reached Subscription started · 2025-07-01").waitFor();
    const calls = await page.evaluate(() => window.funnelCalls);
    expect(calls.map(call => call.offset)).toEqual([0, 50, 100, 50, 0, 0]);
    expect(calls.every(call => call.as_of === asOf && call.limit === 50 && call.step === 2)).toBe(true);
    expect(calls[4]).toMatchObject({cohort: "dropped", breakdown_value: "missing"});
    expect(calls[5]).toMatchObject({cohort: "reached", bucket: "2025-07-01"});
    expect(await page.evaluate(() => document.documentElement.scrollWidth)).toBeLessThanOrEqual(400);
  } finally {
    await page.close();
  }
});
