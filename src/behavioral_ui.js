(() => {
  const byId = id => document.getElementById(id);
  const url = new URLSearchParams(location.search);
  const kind = Object.keys(insightKinds).find(key => insightKinds[key].path === location.pathname);
  const range = byId("range");
  const fields = byId("fields");
  const status = byId("status");
  const results = byId("analysis");
  const durations = {today:0,"24h":1,"72h":3,"7d":7,"14d":14,"30d":30,quarter:90};
  for (const [value, label] of [["7d","Past 7 days"],["30d","Past 30 days"],["quarter","Past 90 days"],["custom","Custom range"]]) {
    range.add(new Option(label, value));
  }
  let plugin, record, request;
  function showDates() {
    const custom = range.value === "custom";
    byId("from-label").hidden = byId("to-label").hidden = !custom;
    byId("from").required = byId("to").required = custom;
  }
  function readBounds() {
    if (range.value === "custom") {
      const start = new Date(byId("from").value + "Z");
      const end = new Date(byId("to").value + "Z");
      if (!(start < end)) throw new Error("Choose a start time before the end time.");
      return {date_from:start.toISOString(),date_to:end.toISOString()};
    }
    const end = new Date();
    const start = new Date(end);
    const calendar = /^utc_days_(\d{1,3})$/.exec(range.value);
    if (calendar && Number(calendar[1]) <= 366) {
      start.setUTCHours(0,0,0,0);
      start.setUTCDate(start.getUTCDate() - Number(calendar[1]));
      end.setUTCHours(24,0,0,0);
    } else if (range.value === "today") start.setUTCHours(0,0,0,0);
    else if (Object.hasOwn(durations, range.value)) start.setUTCDate(start.getUTCDate() - durations[range.value]);
    else {
      const years = {year:1,"2y":2,"5y":5}[range.value];
      if (!years) throw new Error("Choose a supported date range.");
      start.setUTCFullYear(start.getUTCFullYear() - years);
    }
    return {date_from:start.toISOString(),date_to:end.toISOString()};
  }
  function setRange(query) {
    const bounds = ["date_from","date_to"].map(key => url.get(key) || query[key]);
    const preset = bounds.some(Boolean) ? "custom" : query.date_preset || "30d";
    if (![...range.options].some(option => option.value === preset)) {
      const calendar = /^utc_days_(\d{1,3})$/.exec(preset);
      const label = calendar ? `Today and previous ${calendar[1]} UTC days` : preset;
      range.add(new Option(label,preset));
    }
    range.value = preset;
    const now = Date.now();
    byId("from").value = new Date(bounds[0] || now - 30*86400000).toISOString().slice(0,-1);
    byId("to").value = new Date(bounds[1] || now).toISOString().slice(0,-1);
    showDates();
  }
  async function run() {
    request?.abort();
    const controller = new AbortController();
    request = controller;
    status.textContent = "Loading results…";
    results.replaceChildren();
    results.hidden = true;
    try {
      const definition = plugin.read(fields);
      const bounds = readBounds();
      const result = await queryBehavioralInsight(kind, definition, bounds, undefined, controller.signal);
      if (controller.signal.aborted) return;
      plugin.render(results, result, {
        contributors: selection => queryBehavioralInsight(kind, definition, bounds, {...selection,as_of:result.as_of}, controller.signal),
        saveCohort: (name, selection) => requestJson("/analytics/api/cohorts", null, {
          method:"POST", headers:{"Content-Type":"application/json"},
          body:JSON.stringify({name, source:{definition, ...bounds, as_of:result.as_of, ...selection}}),
        }),
      });
      results.hidden = false;
      status.textContent = "";
    } catch (error) {
      if (!controller.signal.aborted) status.textContent = error.message;
    }
  }
  function saveInsight() {
    let query;
    try {
      const definition = plugin.read(fields);
      const bounds = readBounds();
      query = {kind,definition:JSON.stringify(definition),...(range.value === "custom" ? bounds : {date_preset:range.value})};
    } catch (error) { status.textContent = error.message; return; }
    const {dialog,body,status:feedback,signal} = insightDialog("Save insight");
    const form = document.createElement("form");
    const name = insightTextField(form, "Insight name", "name", record?.name || "");
    name.required = true;
    name.maxLength = 120;
    const submit = insightSubmit(form, "Save");
    body.append(form);
    name.focus();
    form.addEventListener("submit", async event => {
      event.preventDefault();
      submit.disabled = true;
      try {
        const saved = await requestJson("/analytics/api/insights", null, {
          method:"POST", headers:{"Content-Type":"application/json"}, body:JSON.stringify({name:name.value,query}), signal,
        });
        dialog.close();
        location.assign(saved.url);
      } catch (error) { if (!signal.aborted) feedback.textContent = error.message; submit.disabled = false; }
    });
  }
  async function boot() {
    byId("picker").append(insightKindPicker(kind));
    byId("library").addEventListener("click", showSavedInsights);
    range.addEventListener("change", showDates);
    plugin = await insightModule(kind);
    if (url.has("insight")) {
      record = await requestJson("/analytics/api/insights/" + encodeURIComponent(url.get("insight")));
      if (record.query.kind !== kind) { location.replace(record.url); return; }
      if (kind === "funnel") byId("library").after(insightButton("Alerts", () => showInsightAlerts(record)));
    }
    byId("title").textContent = record?.name || plugin.label;
    document.title = byId("title").textContent + " · Hogflare";
    const def = record ? JSON.parse(record.query.definition) :
      (typeof plugin.defaultDefinition === "function" ? plugin.defaultDefinition() : structuredClone(plugin.defaultDefinition));
    if (kind === "retention" && !record && url.has("cohort_id")) def.cohort_id = url.get("cohort_id");
    plugin.editor(fields, def);
    setRange(record?.query || {});
    byId("run").disabled = byId("save").disabled = false;
    byId("save").addEventListener("click", saveInsight);
    byId("editor").addEventListener("submit", event => { event.preventDefault(); run(); });
    byId("editor").addEventListener("input", () => {
      request?.abort();
      results.hidden = true;
      status.textContent = "Run the analysis to see updated results.";
    });
    if (record) await run();
  }
  boot().catch(error => { status.textContent = error.message; });
})();
