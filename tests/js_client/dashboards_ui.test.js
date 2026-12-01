const { test, expect } = require("bun:test");
const { readFile } = require("node:fs/promises");
const { join } = require("node:path");
const { chromium } = require("playwright");

test("order saved insights, apply a shared range and open a filtered replay", async () => {
  const src = join(__dirname, "../../src");
  const [template, nav, script, css, analytics, releaseScript] = await Promise.all(
    ["dashboards.html", "reviewer_nav.html", "insights_ui.js", "reviewer.css", "app_ui.html", "release_ui.js"].map(name => readFile(join(src,name), "utf8"))
  );
  const insights = ["Activation", "Checkout", "Returning"].map((name, i) => ({
    id: String(i + 1), name,
    query: {metric:"events.unique_users", event_name:name, date_preset:"7d", granularity:"day",
      property_key:"plan", property_value:"pro", compare_previous:"true",
      ...(i ? {breakdown_property:"region"} : {dimension:"events.browser", distinct_id:"alex", session_id:"demo-session",
        semantic_filters:'{"events.geo_country_code":["US"]}',limit:"15"})}
  }));
  let board;
  const reads = [];
  const browser = await chromium.launch();
  try {
    const page = await browser.newPage();
    const errors = [];
    page.on("pageerror", error => errors.push(error.message));
    page.setDefaultTimeout(4000);
    await page.route("**/*", async route => {
      const req = route.request();
      const url = new URL(req.url());
      const query = Object.fromEntries(url.searchParams);
      const reply = json => route.fulfill({json});
      switch (url.pathname) {
        case "/dashboards": return route.fulfill({contentType:"text/html",body:template.replace("<!-- reviewer-navigation -->",() => nav)});
        case "/analytics": return route.fulfill({contentType:"text/html",body:analytics.replace("<!-- reviewer-navigation -->",() => nav)});
        case "/static/insights-ui.js": return route.fulfill({contentType:"text/javascript",body:script});
        case "/static/release-ui.js": return route.fulfill({contentType:"text/javascript",body:releaseScript});
        case "/analytics/api/releases": return reply({markers:[]});
        case "/static/reviewer.css": return route.fulfill({contentType:"text/css",body:css});
        case "/analytics/api/dashboards":
          if (req.method() === "GET") return reply({dashboards:board ? [board] : [], next_cursor:null});
          board = {...req.postDataJSON(),id:"demo",revision:1};
          return reply(board);
        case "/analytics/api/dashboards/demo":
          if (req.method() === "PUT") board = {...req.postDataJSON(),id:"demo",revision:2};
          return reply(board);
        case "/analytics/api/insights": return reply({insights,next_cursor:null});
        case "/analytics/api/charts": {
          reads.push(query);
          if (query.panel === "contributors") return reply({contributors:[{distinct_id:"alex",session_id:"checkout-session",
            event:"Checkout",created_at:"2026-04-12T07:14:22Z"}]});
          const rows = query.dimension === "events.browser"
            ? [{title:"Browsers",model:"events",dimension:"browser",metric:query.metric,rows:[{label:"Safari",value:2},{label:"Other",value:1,is_other:true}]}]
            : [{title:"region",model:"events",dimension:"property:region",metric:query.metric,rows:[{label:"US",value:2}]}];
          return reply({focus:{metric:query.metric, metric_label:"People", granularity:"day",dimension:query.dimension || "events.event_type",dimension_label:"Browser"},
            series:[{bucket:"2026-04-12",focused_value:2}],summary:[{semantic_ref:query.metric,display_value:"2",previous_value:1}],
            breakdowns:query.panel === "focus_breakdown" ? rows : []});
        }
        case "/replay": return route.fulfill({contentType:"text/html",body:"<p>Recording</p>"});
      }
      if (url.pathname.startsWith("/analytics/api/insights/")) return reply(insights.find(i => url.pathname.endsWith("/"+i.id)));
      return route.abort();
    });
    await page.goto("http://hogflare.test/dashboards");
    await page.getByRole("button",{name:"New dashboard"}).click();
    await page.getByLabel("Dashboard name").fill("Activation overview");
    for (const insight of insights) {
      await page.getByLabel("Saved insight").selectOption(insight.id);
      await page.getByRole("button",{name:"Add insight"}).click();
    }
    await page.getByRole("button",{name:"Move Checkout up"}).click();
    await page.getByRole("button",{name:"Save dashboard"}).click();
    await page.waitForURL("**/dashboards?id=demo");
    await page.getByRole("button",{name:"Explore contributors"}).nth(2).waitFor();
    expect(await page.locator("article h2").allTextContents()).toEqual(["Checkout","Activation","Returning"]);
    await page.getByLabel("From (UTC)").fill("2026-04-01");
    await page.getByLabel("Through (UTC)").fill("2026-04-30");
    await page.getByRole("button",{name:"Apply range"}).click();
    await page.getByRole("button",{name:"Explore contributors"}).nth(2).waitFor();
    const april = reads.filter(r => r.panel === "series" && r.date_from === "2026-04-01T00:00:00.000Z");
    expect(april.map(r => r.event_name).sort()).toEqual(["Activation","Checkout","Returning"]);
    for (const r of april) {
      expect(r.date_to).toBe("2026-05-01T00:00:00.000Z");
      expect(r.date_preset).toBeUndefined();
      expect(r.property_value).toBe("pro");
    }
    const share = page.url();
    await page.reload();
    await page.getByRole("button",{name:"Explore contributors"}).nth(2).waitFor();
    expect(page.url()).toBe(share);
    const activation = page.getByRole("article").filter({has:page.getByRole("heading",{name:"Activation"})});
    expect(await activation.getByRole("button",{name:/Other/}).isDisabled()).toBe(true);
    await activation.getByRole("button",{name:/Safari/}).click();
    await page.getByRole("link",{name:"alex"}).waitFor();
    expect(JSON.parse(reads.at(-1).semantic_filters)).toEqual({"events.geo_country_code":["US"],"events.browser":["Safari"]});
    await page.getByRole("button",{name:"Close",exact:true}).click();
    const loaded = page.waitForRequest(request => {
      const url = new URL(request.url());
      return url.pathname === "/analytics/api/charts" && url.searchParams.get("panel") === "series";
    });
    await activation.getByRole("link",{name:"Activation"}).click();
    const effective = Object.fromEntries(new URL((await loaded).url()).searchParams);
    expect(effective).toMatchObject({dimension:"events.browser",distinct_id:"alex",session_id:"demo-session",
      limit:"15",event_name:"Activation",property_value:"pro",semantic_filters:'{"events.geo_country_code":["US"]}',
      date_from:"2026-04-01T00:00:00.000Z",date_to:"2026-05-01T00:00:00.000Z"});
    const constraints = [["Person: alex", "distinct_id"], ["Session: demo-session", "session_id"], ["Result limit: 15", "limit"]];
    const remaining = new URLSearchParams(effective);
    for (const [label, key] of constraints) {
      const remove = page.getByRole("button",{name:"Remove " + label, exact:true});
      await remove.waitFor();
      expect(await remove.locator("..").innerText()).toContain(label);
      remaining.delete(key);
      const changed = page.waitForRequest(request => {
        const url = new URL(request.url());
        return url.pathname === "/analytics/api/charts" && url.searchParams.get("panel") === "series" && !url.searchParams.has(key);
      });
      await remove.click();
      expect(Object.fromEntries(new URL((await changed).url()).searchParams)).toEqual(Object.fromEntries(remaining));
      await remove.waitFor({state:"detached"});
      expect(new URL(page.url()).searchParams.has(key)).toBe(false);
    }
    await page.goto(share);
    const checkout = page.getByRole("article").filter({has:page.getByRole("heading",{name:"Checkout"})});
    await checkout.getByRole("button",{name:/US/}).click();
    await page.getByRole("link",{name:"alex"}).waitFor();
    expect(reads.at(-1)).toMatchObject({event_name:"Checkout",property_key:"plan",property_value:"pro",breakdown_value:"US",
      date_from:"2026-04-01T00:00:00.000Z", date_to:"2026-05-01T00:00:00.000Z"});
    await page.getByRole("link",{name:"View session · Checkout"}).click();
    const replay = new URL(page.url());
    expect(replay.pathname).toBe("/replay");
    expect(replay.searchParams.get("session_id")).toBe("checkout-session");
    expect(replay.searchParams.get("event_at")).toBe("2026-04-12T07:14:22Z");
    expect(errors).toEqual([]);
  } finally { await browser.close(); }
}, 20000);
