const { test, expect } = require("bun:test");
const { readFile } = require("node:fs/promises");
const { join } = require("node:path");
const { chromium } = require("playwright");

// Exercise the shipped page in Chromium. The HTTP fixture deliberately records
// query parameters so a view that silently loses filters cannot pass.
test("author, explore and reopen a project insight", async () => {
  const browser = await chromium.launch({ headless: true });
  try {
    const page = await browser.newPage();
    page.setDefaultTimeout(5000);
    const src = join(__dirname, "../../src");
    const template = await readFile(join(src, "app_ui.html"), "utf8");
    const nav = await readFile(join(src, "reviewer_nav.html"), "utf8");
    const css = await readFile(join(src, "reviewer.css"), "utf8");
    const html = template.replace("<!-- reviewer-navigation -->", () => nav);
    const js = await readFile(join(src, "insights_ui.js"), "utf8");
    const releaseJs = await readFile(join(src, "release_ui.js"), "utf8");
    const uncaught = [];
    const requests = [];
    let saved;
    let degraded = false;
    let readinessChecks = 0;
    let apiEnabled = false;
    let alertRule;
    let finishMarkerRequest;
    const firstMarkerRequest = new Promise(resolve => { finishMarkerRequest = resolve; });
    const marker = {id:"flag-2", kind:"rollback", label:"Flag rollback · r2", flags:["checkout"], at:"2026-05-12T03:00:00Z"};
    page.on("pageerror", error => uncaught.push(error.message));
    await page.route("**/*", async route => {
      const url = new URL(route.request().url());
      if (url.pathname === "/analytics") return route.fulfill({contentType:"text/html", body:html});
      if (url.pathname === "/static/reviewer.css") return route.fulfill({contentType:"text/css", body:css});
      if (url.pathname === "/static/insights-ui.js") return route.fulfill({contentType:"text/javascript", body:js});
      if (url.pathname === "/static/release-ui.js") return route.fulfill({contentType:"text/javascript", body:releaseJs});
      if (url.pathname === "/analytics/api/releases") {
        if (route.request().method() === "POST") return route.fulfill({status:201, json:{...marker, ...route.request().postDataJSON()}});
        await firstMarkerRequest;
        return route.fulfill({json:{markers:[marker]}});
      }
      if (url.pathname === "/analytics/api/releases/flag-2/impact") {
        expect(url.searchParams.get("flag")).toBe("checkout");
        return route.fulfill({json:{
          at:"2026-05-12T03:00:00Z", start:"2026-05-11T03:00:00Z", end:"2026-05-13T03:00:00Z",
          periods:{before:{eligible:3,converted:1}, after:{eligible:5,converted:3}},
          flag:"checkout",conversion_event:"signup",exposures:[{period:"after",variant:"blue",exposed_people:1,eligible:2,converted:1}],
          issues:[{fingerprint:"new-issue",label:"TypeError"}], new_issue_count:1, sessions:[{id:"s4",at:"2026-05-12T05:00:00Z"}],
        }});
      }
      if (url.pathname === "/replay/api/event-catalog") {
        return route.fulfill({json:{events:[{name:"Workspace Created", count:36}]}});
      }
      if (url.pathname === "/analytics/api/insights") {
        if (route.request().method() === "POST") {
          saved = { ...route.request().postDataJSON(), id:"demo-insight" };
          return route.fulfill({ status:201, json:saved });
        }
        return route.fulfill({json:{insights:[saved], next_cursor:null}});
      }
      if (url.pathname === "/analytics/api/insights/demo-insight") return route.fulfill({json:saved});
      if (url.pathname === "/analytics/api/insights/demo-insight/access") {
        if (route.request().method() === "POST") {
          apiEnabled = true;
          return route.fulfill({status:201, json:{token:"test-token", endpoint:"/api/insights/demo-insight/results"}});
        }
        if (route.request().method() === "DELETE") apiEnabled = false;
        return route.fulfill({json:{enabled:apiEnabled}});
      }
      if (url.pathname === "/analytics/api/insights/demo-insight/alerts/test") {
        expect(route.request().postDataJSON()).toEqual({name:"Adoption dropped", period:"hour", operator:"decrease_percent", threshold:25, enabled:true});
        return route.fulfill({json:{state:"breached", window:{start:"2026-05-12T03:00:00Z", end:"2026-05-12T04:00:00Z"}, value:-50, previous:8, current:4}});
      }
      if (url.pathname === "/analytics/api/insights/demo-insight/alerts") {
        if (route.request().method() === "POST") {
          alertRule = {id:"demo-alert", revision:1, spec:route.request().postDataJSON()};
          return route.fulfill({status:201,json:alertRule});
        }
        return route.fulfill({json:{supported:true, webhook_configured:true, rules:alertRule ? [alertRule] : []}});
      }
      if (url.pathname === "/analytics/api/insights/demo-insight/alerts/demo-alert") {
        const input = route.request().postDataJSON();
        expect(input.revision).toBe(alertRule.revision);
        if (route.request().method() === "PUT") {
          alertRule = {...alertRule, revision:2, spec:input.spec};
          return route.fulfill({json:alertRule});
        }
        expect(route.request().method()).toBe("DELETE");
        alertRule = undefined;
        return route.fulfill({json:{deleted:true}});
      }
      if (url.pathname === "/analytics/api/readiness") {
        readinessChecks += 1;
        return route.fulfill({json:{status:"degraded", checks:[{name:"warehouse", status:"unavailable", detail:"Check the Iceberg catalog connection."}]}});
      }
      if (url.pathname === "/analytics/api/charts") {
        if (degraded) return route.fulfill({status:503, json:{error:"Query service unavailable"}});
        const query = Object.fromEntries(url.searchParams);
        requests.push(query);
        if (query.panel === "contributors") {
          return route.fulfill({json:{contributors:[{distinct_id:"alex", identity_id:"person-a", session_id:"session-a", event:"Workspace Created", created_at:"2026-05-12T03:00:00Z"}], has_more:false}});
        }
        const focus = {metric:query.metric, metric_label:"Users", dimension:"events.event_type", dimension_label:"Event", granularity:"day"};
        const response = {focus, summary:[], series:[], breakdowns:[]};
        if (query.panel === "summary") response.summary = [
          {label:"Users", value:12, previous_value:9, display_value:"12", model:"events", metric:"unique_users", semantic_ref:"events.unique_users"},
        ];
        if (query.panel === "series") response.series = [
          {bucket:"2026-05-11", focused_value:4, previous_value:3},
          {bucket:"2026-05-12", focused_value:8, previous_value:6},
        ];
        if (query.panel === "focus_breakdown") response.breakdowns = [
          {title:"tier", model:"events", dimension:"property:tier", metric:query.metric, rows:[{label:"Pro", value:12, percent:100}]},
        ];
        return route.fulfill({json:response});
      }
      return route.abort();
    });
    await page.goto("http://hogflare.test/analytics?date_from=2026-05-11T12%3A00%3A00Z&date_to=2026-05-13T00%3A00%3A00Z");
    await page.getByRole("button", {name:/Explore 2026-05-11 UTC/}).waitFor();
    await page.waitForSelector(".chart-overview[aria-busy=false]");
    finishMarkerRequest();
    await page.getByRole("button", {name:"Inspect release Flag rollback · r2 · checkout"}).click();
    const impact = page.getByRole("dialog", {name:"Flag rollback · r2 · checkout"});
    await impact.getByText("3 converted / 5 eligible sessions (60%)").waitFor();
    await impact.getByText("after · blue · 1 exposed person · 1 converted / 2 eligible sessions (50%)").waitFor();
    expect(await impact.getByRole("link", {name:"TypeError"}).getAttribute("href")).toBe("/errors?issue=new-issue");
    expect(await impact.getByRole("link", {name:"s4"}).getAttribute("href")).toContain("session_id=s4");
    await impact.getByRole("button", {name:"Close"}).click();
    async function markDeployment() {
      await page.getByRole("button", {name:"Mark deployment"}).click();
      await page.getByLabel("Release name").fill("Checkout deploy");
      const refreshed = page.waitForRequest(req => req.url().includes("/api/releases?") && req.method() === "GET");
      await page.getByRole("button", {name:"Save deployment"}).click();
      const params = new URL((await refreshed).url()).searchParams;
      await page.getByRole("dialog", {name:/Checkout deploy/}).getByRole("button", {name:"Close"}).click();
      return params;
    }
    const customRange = await markDeployment();
    expect(customRange.get("date_from")).toBe("2026-05-11T12:00:00.000Z");
    expect(customRange.get("date_to")).toBe("2026-05-13T00:00:00.000Z");
    await page.getByRole("button", {name:"All events · Total events"}).click();
    const editor = page.getByRole("dialog", {name:"Edit insight"});
    await editor.getByLabel("Event", {exact:true}).fill("Workspace Created");
    await editor.locator("option[value='Workspace Created']").waitFor({state:"attached"});
    await editor.getByLabel("Measure").selectOption("events.unique_users");
    await editor.getByLabel("Filter by event property").fill("plan");
    await editor.getByLabel("Property equals").fill("paid");
    await editor.getByLabel("Break down by event property").fill("tier");
    await editor.getByLabel("Compare with the previous period").check();
    await editor.getByRole("button", {name:"Apply"}).click();
    await page.getByRole("button", {name:"Pro 12"}).click();
    await page.getByRole("link", {name:"Activity for alex"}).waitFor();
    let query = requests.findLast(request => request.panel === "contributors");
    expect(query).toMatchObject({event_name:"Workspace Created", metric:"events.unique_users", property_key:"plan", property_value:"paid", breakdown_property:"tier", breakdown_value:"Pro", compare_previous:"true"});
    const link = new URL(await page.getByRole("link", {name:/View session/}).getAttribute("href"), page.url());
    expect(link.searchParams.get("event_at")).toBe("2026-05-12T03:00:00Z");
    await page.getByRole("button", {name:"Close", exact:true}).click();
    await page.getByRole("button", {name:/Explore 2026-05-11 UTC/}).press("Enter");
    await page.getByRole("link", {name:"Activity for alex"}).waitFor();
    query = requests.findLast(request => request.panel === "contributors");
    expect(query.date_from).toBe("2026-05-11T12:00:00.000Z");
    expect(query.date_to).toBe("2026-05-13T00:00:00.000Z");
    expect(query.bucket_from).toBe("2026-05-11T00:00:00.000Z");
    expect(query.bucket_to).toBe("2026-05-12T00:00:00.000Z");
    await page.getByLabel("Contribution period").selectOption("previous");
    await page.getByRole("link", {name:"Activity for alex"}).waitFor();
    query = requests.findLast(request => request.panel === "contributors");
    expect(query.date_from).toBe("2026-05-10T00:00:00.000Z");
    expect(query.bucket_from).toBe("2026-05-09T12:00:00.000Z");
    await page.getByRole("button", {name:"Close", exact:true}).click();
    await page.getByRole("button", {name:"Explore people and sessions"}).click();
    await page.getByRole("link", {name:"Activity for alex"}).waitFor();
    expect(requests.findLast(request => request.panel === "contributors").bucket_from).toBeUndefined();
    await page.getByRole("button", {name:"Close", exact:true}).click();
    await page.getByRole("button", {name:"Save insight"}).click();
    await page.getByLabel("Insight name").fill("Paid workspace adoption");
    await page.getByRole("button", {name:"Save", exact:true}).click();
    await page.waitForURL("**/analytics?insight=demo-insight");
    expect(saved.query).toMatchObject({date_from:"2026-05-11T12:00:00.000Z", property_value:"paid", metric:"events.unique_users"});
    await page.getByRole("button", {name:"Saved insights"}).click();
    await page.getByRole("button", {name:"API access"}).click();
    const access = page.getByRole("dialog", {name:"Insight API access"});
    await access.getByRole("button", {name:"Create token"}).click();
    expect(await access.getByLabel("Example API request").inputValue()).toContain("Authorization: Bearer test-token");
    await access.getByRole("button", {name:"Close"}).click();
    await page.getByRole("button", {name:"API access"}).click();
    await access.getByRole("button", {name:"Revoke token"}).waitFor();
    expect(await access.getByLabel("Example API request").count()).toBe(0);
    await access.getByRole("button", {name:"Revoke token"}).click();
    await access.getByRole("button", {name:"Create token"}).waitFor();
    expect(apiEnabled).toBe(false);
    await access.getByRole("button", {name:"Close"}).click();
    await page.getByRole("link", {name:"Paid workspace adoption"}).click();
    await page.reload();
    await page.getByRole("button", {name:"Workspace Created · Unique people"}).waitFor();
    expect(await page.locator("#activeTitle").innerText()).toBe("Paid workspace adoption");
    await page.getByRole("button", {name:"Alerts", exact:true}).click();
    const alerts = page.getByRole("dialog", {name:"Insight alerts"});
    await alerts.getByRole("button", {name:"New alert"}).click();
    await alerts.getByLabel("Alert name").fill("Adoption dropped");
    await alerts.getByLabel("Completed UTC period").selectOption("hour");
    await alerts.getByLabel("Condition").selectOption("decrease_percent");
    await alerts.getByLabel("Threshold").fill("25");
    await alerts.getByRole("button", {name:"Test condition"}).click();
    await alerts.getByText(/Breached · -50% change.*8 → 4.*UTC/).waitFor();
    expect(alertRule).toBeUndefined();
    await alerts.getByRole("button", {name:"Save alert"}).click();
    await alerts.getByText("Adoption dropped", {exact:true}).waitFor();
    await alerts.getByRole("button", {name:"Edit"}).click();
    await alerts.getByLabel("Send notifications").uncheck();
    await alerts.getByRole("button", {name:"Save alert"}).click();
    await alerts.getByText(/Paused · Hourly/).waitFor();
    await alerts.getByRole("button", {name:"Delete", exact:true}).click();
    await alerts.getByRole("button", {name:"Delete alert"}).click();
    await alerts.getByText("Alert deleted.").waitFor();
    expect(alertRule).toBeUndefined();
    await alerts.getByRole("button", {name:"Close"}).click();

    saved.query.date_preset = "7d";
    await page.goto("http://hogflare.test/analytics?insight=demo-insight&date_from=2026-05-11T10:00:00Z&date_to=2026-05-11T11:00:00Z");
    await page.getByRole("button", {name:"Workspace Created · Unique people"}).waitFor();
    await page.waitForSelector(".chart-overview[aria-busy=false]");
    const linked = requests.findLast(request => request.panel === "series");
    expect(linked.date_from).toBe("2026-05-11T10:00:00.000Z");
    expect(linked.date_to).toBe("2026-05-11T11:00:00.000Z");
    expect(new URL(page.url()).searchParams.get("insight")).toBe("demo-insight");
    expect(new URL(page.url()).searchParams.get("date_to")).toBe("2026-05-11T11:00:00Z");
    await page.getByLabel("Date range", {exact:true}).last().click();
    await page.getByRole("button", {name:"Past 7d", exact:true}).click();
    await page.waitForSelector(".chart-overview[aria-busy=false]");
    await page.clock.setFixedTime(new Date("2027-01-05T09:00:00Z"));
    const relativeRange = await markDeployment();
    expect(relativeRange.get("date_to")).toBe("2027-01-05T09:00:00.000Z");
    await page.getByRole("button", {name:"Save insight", exact:true}).click();
    await page.getByLabel("Insight name").fill("Weekly adoption");
    await page.getByRole("button", {name:"Save", exact:true}).click();
    await page.waitForURL("**/analytics?insight=demo-insight");
    expect(saved.query.date_preset).toBe("7d");
    expect(saved.query.date_from).toBeUndefined();
    degraded = true;
    await page.reload();
    await page.getByRole("alert").waitFor();
    expect(await page.getByRole("alert").innerText()).toContain("Query service unavailable");
    expect(readinessChecks).toBe(0);
    await page.getByRole("button", {name:"Check connections"}).click();
    await page.getByText("Check the Iceberg catalog connection.").waitFor();
    expect(readinessChecks).toBe(1);
    expect(uncaught).toEqual([]);
  } finally {
    await browser.close();
  }
}, 30_000);
