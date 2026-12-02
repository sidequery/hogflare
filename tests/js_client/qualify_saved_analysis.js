const assert = require("node:assert/strict");

// Exercise the deployed reviewer, query service and warehouse through the same
// browser context as the existing chart-to-replay qualification.
module.exports = async function qualifySavedAnalysis(page, host, name, kind, definition) {
  const endpoint = path => new URL(path, host).href;
  const save = await page.request.post(endpoint("/analytics/api/insights"), {data:{
    name, query:{kind, definition:JSON.stringify(definition), date_preset:"7d"},
  }});
  assert.equal(save.status(), 201, await save.text());
  const saved = await save.json();
  await page.goto(endpoint(saved.url));
  await page.getByRole("region", {name:"Insight results"}).waitFor();
  assert.equal(await page.getByLabel("Insight type").inputValue(), kind);
  await page.getByRole("button", {name:"Save insight",exact:true}).click();
  await page.getByLabel("Insight name").fill(name + " copy");
  await page.getByRole("button", {name:"Save",exact:true}).click();
  await page.waitForURL(current => current.searchParams.get("insight") !== saved.id);
  await page.getByRole("heading", {name:name + " copy",exact:true}).waitFor();
  await page.getByRole("region", {name:"Insight results"}).waitFor();

  const grant = await page.request.post(endpoint("/analytics/api/insights/" + saved.id + "/access"));
  assert.equal(grant.status(), 201);
  const {token} = await grant.json();
  const response = await fetch(endpoint("/api/insights/" + saved.id + "/results"), {headers:{Authorization:"Bearer " + token}});
  assert.equal(response.status, 200);
  assert.match(response.headers.get("cache-control"), /no-store/);
  const payload = await response.json();
  assert.equal(payload.kind, kind);
  assert.equal(payload.id, saved.id);
  assert.equal(payload.result.contributors, undefined);
  assert.ok(payload.period.date_from && payload.period.date_to);
  const restricted = await fetch(endpoint("/api/insights/" + saved.id + "/results?panel=contributors"), {
    headers:{Authorization:"Bearer " + token},
  });
  assert.equal(restricted.status, 400);

  const board = await page.request.post(endpoint("/analytics/api/dashboards"), {data:{name,tiles:[saved.id]}});
  assert.equal(board.status(), 201);
  await page.goto(endpoint("/dashboards?id=" + (await board.json()).id));
  const tile = page.getByRole("article").filter({has:page.getByRole("heading", {name,exact:true})});
  const explore = tile.locator("a.explore");
  await explore.click();
  const url = new URL(page.url());
  assert.equal(url.searchParams.get("insight"), saved.id);
  assert.ok(url.searchParams.has("date_from") && url.searchParams.has("date_to"));
  await page.getByRole("region", {name:"Insight results"}).waitFor();
  return saved.id;
};
