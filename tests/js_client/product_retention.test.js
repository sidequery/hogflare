const { test, expect } = require("bun:test");
const { join } = require("node:path");
const { chromium } = require("playwright");

test("configure retention, inspect mature cohorts, and seek to the contributing return", async () => {
  const browser = await chromium.launch();
  try {
    const page = await browser.newPage({viewport: {width: 375, height: 780}});
    const errors = [];
    const requests = [];
    page.on("pageerror", error => errors.push(error.message));
    page.setDefaultTimeout(4000);
    const src = join(__dirname, "../../src");
    await page.route("http://hogflare.test/**", async route => {
      const path = new URL(route.request().url()).pathname;
      if (path === "/analytics") return route.fulfill({contentType: "text/html", body: `
        <!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
        <link rel="stylesheet" href="/static/reviewer.css">
        <script src="/static/insights_ui.js"></script><script src="/static/product_retention.js"></script></head>
        <body><main class="workbench"><form id="editor"></form><div id="result"></div><div id="tile"></div></main></body></html>`});
      if (path === "/static/reviewer.css") {
        return route.fulfill({path: join(src, "reviewer.css"), contentType: "text/css"});
      }
      if (path === "/static/insights_ui.js" || path === "/static/product_retention.js") {
        return route.fulfill({path: join(src, path.split("/").at(-1)), contentType: "application/javascript"});
      }
      if (path === "/replay") return route.fulfill({body: "Recording"});
      if (path === "/contributors") {
        const query = Object.fromEntries(new URL(route.request().url()).searchParams);
        requests.push(query);
        if (query.offset === "0") return route.fulfill({json: {has_more: true, contributors: [{
          identity_id: "person-one",
          start: {distinct_id: "anonymous-1", event: "Workspace created", session_id: "entry#session",
            created_at: "2026-05-11T09:27:00+00:00", has_replay: true},
          return: {distinct_id: "known-actor", event: "Report opened", session_id: "return?session",
            created_at: "2026-05-12T05:18:21.512000+00:00", has_replay: true},
        }]}});
        return route.fulfill({json: {has_more: false, contributors: [{
          identity_id: "person-two",
          start: {distinct_id: "second", event: "Workspace created", session_id: null,
            created_at: "2026-05-11T10:27:00+00:00", has_replay: false},
          return: {distinct_id: "second", event: "Report opened", session_id: "unrecorded",
            created_at: "2026-05-12T08:12:00+00:00", has_replay: false},
        }]}});
      }
      return route.abort();
    });
    await page.goto("http://hogflare.test/analytics");
    await page.evaluate(() => window.behavioralInsights.retention.editor(document.querySelector("#editor")));
    await page.getByLabel("Start event", {exact: true}).fill("Workspace created");
    await page.getByLabel("Return event", {exact: true}).fill("Report opened");
    await page.getByLabel("Cohort interval").selectOption("week");
    await page.getByLabel("Periods after start").fill("31");
    expect(await page.evaluate(() => {
      try { window.behavioralInsights.retention.read(document.querySelector("#editor")); }
      catch (error) { return error.message; }
    })).toContain("from 1 to 30");
    await page.getByLabel("Periods after start").fill("5");
    await page.getByLabel("Segment by start-event property").fill("pricing.tier");
    const definition = await page.evaluate(() => window.behavioralInsights.retention.read(document.querySelector("#editor")));
    expect(definition).toEqual({
      start_event: "Workspace created", return_event: "Report opened", period: "week", horizon: 5,
      segment_property: "pricing.tier",
    });

    await page.getByLabel("Cohort interval").selectOption("day");
    await page.evaluate(() => {
      const plugin = window.behavioralInsights.retention;
      const definition = plugin.read(document.querySelector("#editor"));
      const groups = [
        {id: "all", label: "All people", cohort_size: 4},
        {id: "pro", label: "Pro", cohort_size: 2},
      ].map(group => {
        const cells = [0, 2, 0, null, null, null].map((retained, period) => {
          const mature = retained !== null;
          const eligible = mature ? group.cohort_size : 0;
          return {period, retained, eligible, mature, rate: mature ? retained / eligible : null};
        });
        return {...group, cohorts: [{date: "2026-05-11", size: group.cohort_size, cells}],
          curve: cells.map(cell => ({...cell, retained: cell.retained || 0}))};
      });
      const result = {definition, as_of: "2026-05-14T12:00:00+00:00", groups};
      plugin.render(document.querySelector("#result"), result, {
        contributors: async (query, options) => (await fetch("/contributors?" + new URLSearchParams(query), options)).json(),
      });
      plugin.renderTile(document.querySelector("#tile"), result);
    });
    const tile = page.locator("#tile");
    await tile.getByRole("img", {name: "Weighted retention curve for All people"}).waitFor();
    expect(await tile.locator(".retention-tile-value").textContent()).toBe("Day 2 · 0% (0 of 4 people returned)");
    const segment = page.getByLabel("Segment · pricing.tier");
    await segment.selectOption("pro");
    await page.getByRole("img", {name: "Weighted retention curve for Pro"}).waitFor();
    const table = page.getByRole("table", {name: "Cohort return rates for Pro"});
    const scroll = await table.locator("..").evaluate(node => ({
      scroll: node.scrollWidth, content: node.clientWidth,
      page: document.documentElement.scrollWidth, viewport: document.documentElement.clientWidth,
    }));
    expect(scroll.scroll).toBeGreaterThan(scroll.content);
    expect(scroll.page).toBe(scroll.viewport);
    expect(await table.locator('[title="Incomplete period"]').count()).toBe(3);
    expect(await table.getByRole("button").count()).toBe(1);
    await table.getByRole("button", {name: /2026-05-11 · Day 1 · 100%/}).press("Enter");
    const dialog = page.getByRole("dialog", {name: "Returning people"});
    await dialog.getByRole("link", {name: "person-one"}).waitFor();
    expect(await dialog.getByRole("link", {name: "Start replay"}).getAttribute("href"))
      .toBe("/replay?session_id=entry%23session&event_at=2026-05-11T09%3A27%3A00%2B00%3A00");
    await dialog.getByRole("button", {name: "Load more"}).click();
    await dialog.getByRole("link", {name: "person-two"}).waitFor();
    expect(await dialog.getByRole("link", {name: "Return replay"}).count()).toBe(1);
    expect(requests).toEqual([0, 1].map(offset => ({
      cohort_date: "2026-05-11", period_index: "1", group_id: "pro", offset: String(offset),
      as_of: "2026-05-14T12:00:00+00:00",
    })));
    await dialog.getByRole("link", {name: "Return replay"}).click();
    const replay = new URL(page.url());
    expect(replay.pathname).toBe("/replay");
    expect(replay.searchParams.get("session_id")).toBe("return?session");
    expect(replay.searchParams.get("event_at")).toBe("2026-05-12T05:18:21.512000+00:00");
    expect(errors).toEqual([]);
  } finally {
    await browser.close();
  }
}, 20000);
