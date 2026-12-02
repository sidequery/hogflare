// Authoring and drill-down controls for the existing analytics view.
async function requestJson(path, params, options = {}) {
  const query = params?.toString();
  const response = await fetch(query ? `${path}?${query}` : path, options);
  if (response.ok) return response.json();
  const fallback = response.status === 401 || response.status === 403
    ? "Sign in with project reviewer access, then retry."
    : `Request failed (HTTP ${response.status}).`;
  const body = await response.json().catch(() => ({}));
  const error = new Error(typeof body.error === "string" ? body.error : fallback);
  error.status = response.status;
  throw error;
}

let openedInsight = null;
let insightRelativePreset = "";

const insightKinds = {
  trend: {label: "Trends", path: "/analytics"},
  funnel: {label: "Funnels", path: "/analytics/funnels", script: "/static/product-funnels.js"},
  retention: {label: "Retention", path: "/analytics/retention", script: "/static/product-retention.js"},
};
window.behavioralInsights = {};
const insightModules = new Map();

function insightKindPicker(current) {
  const picker = document.createElement("select");
  picker.setAttribute("aria-label", "Insight type");
  for (const [key, {label}] of Object.entries(insightKinds)) picker.add(new Option(label, key));
  picker.value = current;
  picker.addEventListener("change", () => location.assign(insightKinds[picker.value].path));
  return picker;
}

function insightModule(kind) {
  if (!Object.hasOwn(insightKinds, kind) || !insightKinds[kind].script) throw new Error("Unknown insight type.");
  if (!insightModules.has(kind)) {
    insightModules.set(kind, new Promise((resolve, reject) => {
      const script = document.createElement("script");
      script.src = insightKinds[kind].script;
      script.onload = () => resolve(window.behavioralInsights[kind]);
      script.onerror = () => {
        insightModules.delete(kind);
        reject(new Error("Could not load the insight editor."));
      };
      document.head.append(script);
    }));
  }
  return insightModules.get(kind);
}

function queryBehavioralInsight(kind, definition, bounds, selection, signal) {
  return requestJson("/analytics/api/behavioral-insights", null, {
    method:"POST", headers:{"Content-Type":"application/json"},
    body:JSON.stringify({kind, definition, ...bounds, selection}), signal,
  });
}

async function loadCohortOptions(select, selected, signal) {
  let cursor;
  do {
    const params = new URLSearchParams({limit: "100"});
    if (cursor) params.set("cursor", cursor);
    const page = await requestJson("/analytics/api/cohorts", params, {signal});
    for (const cohort of page.cohorts) select.add(new Option(cohort.name, cohort.id));
    cursor = page.next_cursor;
  } while (cursor);
  select.value = selected || "";
  if (selected && select.value !== selected) throw new Error("The saved cohort is unavailable.");
}

async function showCohortRecordings(selected) {
  const {body, status, signal} = insightDialog("Cohort recordings");
  const picker = document.createElement("select");
  picker.setAttribute("aria-label", "Saved cohort");
  picker.add(new Option("Choose a cohort", ""));
  const list = document.createElement("ul");
  list.className = "insight-results";
  const more = insightButton("Load more recordings", () => load(false));
  more.hidden = true;
  body.append(picker, list, more);
  let cursor, request;
  async function load(reset) {
    request?.abort();
    request = new AbortController();
    const active = AbortSignal.any([signal, request.signal]);
    if (reset) { list.replaceChildren(); cursor = null; }
    more.hidden = true;
    status.textContent = "";
    if (!picker.value) return;
    status.textContent = "Loading recordings…";
    try {
      const page = await requestJson("/analytics/api/cohorts/" + encodeURIComponent(picker.value) + "/recordings",
        new URLSearchParams(cursor || {}), {signal: active});
      if (active.aborted) return;
      for (const row of page.recordings) {
        const link = document.createElement("a");
        link.href = "/replay?" + new URLSearchParams({session_id: row.session_id, ...(row.event_at && {event_at: row.event_at})});
        link.textContent = row.session_id + " · " + new Date(row.started_at).toLocaleString();
        const item = document.createElement("li");
        item.append(link);
        list.append(item);
      }
      cursor = page.next_cursor;
      more.hidden = cursor == null;
      status.textContent = list.childElementCount ? "" : "No recordings for this cohort.";
    } catch (error) {
      if (!active.aborted) { status.textContent = error.message; more.hidden = false; }
    }
  }
  picker.addEventListener("change", () => load(true));
  try {
    await loadCohortOptions(picker, selected, signal);
    if (selected) await load(true);
    else if (picker.options.length === 1) status.textContent = "Save a cohort from a funnel to see its recordings.";
  } catch (error) { if (!signal.aborted) status.textContent = error.message; }
}

function insightField(name) {
  return els.filters.elements.namedItem(name)?.value.trim() || "";
}

function insightButton(text, click) {
  const button = document.createElement("button");
  button.type = "button";
  button.className = "button secondary";
  button.textContent = text;
  button.addEventListener("click", click);
  return button;
}

function insightIcon(name) {
  const paths = {
    events: "M3 16h3l3-10 3 13 3-9 2 3h4",
    folder: "M3 6h7l2 2h9v11H3z",
    save: "M6 4h12v16l-6-4-6 4z",
    calendar: "M4 6h16v14H4z M8 3v6m8-6v6M4 11h16",
    people: "M16 20v-2a4 4 0 0 0-4-4H8a4 4 0 0 0-4 4v2 M10 5a3 3 0 1 0 .01 0 M17 6a3 3 0 0 1 0 6m2 3c1.5.7 2 2 2 4",
    open: "M6 18 18 6M7 6h11v11",
  };
  const svg = document.createElementNS("http://www.w3.org/2000/svg", "svg");
  svg.setAttribute("class", "analytics-glyph");
  svg.setAttribute("viewBox", "0 0 24 24");
  svg.setAttribute("aria-hidden", "true");
  svg.innerHTML = `<path d="${paths[name]}" fill="none" stroke="currentColor" stroke-width="1.7" stroke-linecap="round" stroke-linejoin="round"/>`;
  return svg;
}

function insightDialog(title) {
  const dialog = document.createElement("dialog");
  dialog.className = "insight-dialog";
  const header = document.createElement("header");
  const heading = document.createElement("h2");
  heading.textContent = title;
  dialog.setAttribute("aria-label", title);
  header.append(heading, insightButton("Close", () => dialog.close()));
  const body = document.createElement("div");
  const status = document.createElement("p");
  status.setAttribute("role", "status");
  dialog.append(header, body, status);
  const controller = new AbortController();
  dialog.addEventListener("close", () => {
    controller.abort();
    dialog.remove();
  }, { once: true });
  document.body.append(dialog);
  dialog.showModal();
  return { dialog, body, status, signal: controller.signal };
}

function insightTextField(form, caption, name, initial) {
  const label = document.createElement("label");
  label.textContent = caption;
  const input = document.createElement("input");
  input.type = "text";
  input.name = name;
  input.value = initial;
  label.append(input);
  form.append(label);
  return input;
}

function insightSubmit(form, text) {
  const button = document.createElement("button");
  button.className = "button";
  button.type = "submit";
  button.textContent = text;
  form.append(button);
  return button;
}

function insightQueryLabel() {
  const name = insightField("event_name") || "All events";
  const metric = insightField("metric");
  const measure = metric === "events.capture_events" ? "Total events"
    : metric === "events.unique_users" ? "Unique people" : analyticsMetricLabel(metric);
  return `${name} · ${measure}`;
}

function replaceInsightUrl(params) {
  if (openedInsight && params.toString() !== openedInsight.signature) {
    openedInsight = null;
  }
  replaceUrl(analyticsPath, openedInsight ? savedInsightParams(openedInsight) : params);
}

function savedInsightParams(saved) {
  return new URLSearchParams({insight: saved.id, ...saved.dateOverride});
}

function savedInsightDateOverride(params) {
  const date_from = params.get("date_from");
  const date_to = params.get("date_to");
  if (!date_from || !date_to || !(Date.parse(date_from) < Date.parse(date_to))) return null;
  return {date_from, date_to};
}

function showInsightEditor() {
  const { dialog, body, status, signal } = insightDialog("Edit insight");
  const form = document.createElement("form");
  body.append(form);
  const eventName = insightTextField(form, "Event", "event_name", insightField("event_name"));
  eventName.placeholder = "All events";
  eventName.autocomplete = "off";
  const options = document.createElement("datalist");
  options.id = "insight-event-options";
  eventName.setAttribute("list", options.id);
  form.append(options);
  let timer;
  let seq = 0;
  const loadEvents = async () => {
    const request = ++seq;
    const search = eventName.value.trim();
    try {
      const events = await fetchEventCatalog(search, signal);
      if (request !== seq || signal.aborted || search !== eventName.value.trim()) return;
      options.replaceChildren(...events.map(event => new Option(`${event.name} · ${formatNumber(event.count)} events`, event.name)));
      status.textContent = "";
    } catch (error) {
      if (!signal.aborted && request === seq) status.textContent = `Event suggestions unavailable. ${error.message}`;
    }
  };
  eventName.addEventListener("input", () => {
    clearTimeout(timer);
    timer = setTimeout(loadEvents, 160);
  });
  signal.addEventListener("abort", () => clearTimeout(timer), { once: true });
  loadEvents();

  const measureLabel = document.createElement("label");
  measureLabel.textContent = "Measure";
  const measure = els.metric.cloneNode(true);
  measure.removeAttribute("id");
  measure.name = "metric";
  measure.querySelector('[value="events.capture_events"]').textContent = "Total events";
  measure.querySelector('[value="events.unique_users"]').textContent = "Unique people";
  measure.value = els.metric.value;
  measureLabel.append(measure);
  form.append(measureLabel);
  const property = insightTextField(form, "Filter by event property", "property_key", insightField("property_key"));
  const value = insightTextField(form, "Property equals", "property_value", insightField("property_value"));
  const breakdown = insightTextField(form, "Break down by event property", "breakdown_property", insightField("breakdown_property"));
  const compareLabel = document.createElement("label");
  compareLabel.className = "insight-toggle";
  const compare = document.createElement("input");
  compare.type = "checkbox";
  compare.checked = insightField("compare_previous") === "true";
  compareLabel.append(compare, "Compare with the previous period");
  form.append(compareLabel);
  insightSubmit(form, "Apply");
  form.addEventListener("submit", event => {
    event.preventDefault();
    if (Boolean(property.value.trim()) !== Boolean(value.value.trim())) {
      status.textContent = "Enter both the property and its value.";
      (property.value.trim() ? value : property).focus();
      return;
    }
    if (compare.checked && (!els.dateFrom.value || !els.dateTo.value)) {
      status.textContent = "Choose a bounded date range to compare periods.";
      return;
    }
    if (breakdown.value.trim() && measure.value.startsWith("sessions.")) {
      status.textContent = "Select an event or pageview measure for an event-property breakdown.";
      return;
    }
    for (const input of [eventName, measure, property, value, breakdown]) {
      els.filters.elements.namedItem(input.name).value = input.value.trim();
    }
    els.filters.elements.namedItem("compare_previous").value = compare.checked ? "true" : "";
    syncAnalyticsDimensions();
    dialog.close();
    requestAnalyticsSearch();
  });
  eventName.focus();
}

function showSaveInsight() {
  const { dialog, body, status, signal } = insightDialog("Save insight");
  const form = document.createElement("form");
  body.append(form);
  const name = insightTextField(form, "Insight name", "name", openedInsight?.name || "");
  name.required = true;
  const save = insightSubmit(form, "Save");
  const params = paramsFromForm({mode: "overview"});
  const query = Object.fromEntries(params);
  if (insightRelativePreset) {
    query.date_preset = insightRelativePreset;
    delete query.date_from;
    delete query.date_to;
  }
  form.addEventListener("submit", async event => {
    event.preventDefault();
    if (save.disabled || !name.value.trim()) return;
    save.disabled = true;
    status.textContent = "Saving…";
    try {
      const saved = await requestJson("/analytics/api/insights", null, {
        method: "POST", signal, headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ name: name.value.trim(), query }),
      });
      openedInsight = { ...saved, signature: params.toString() };
      replaceInsightUrl(params);
      els.activeTitle.textContent = saved.name;
      dialog.close();
      setStatus("Insight saved", true);
    } catch (error) {
      if (!signal.aborted) status.textContent = error.message;
      save.disabled = false;
    }
  });
  name.focus();
}

async function showSavedInsights() {
  const { body, status, signal } = insightDialog("Saved insights");
  const list = document.createElement("div");
  list.className = "insight-results";
  let cursor;
  const more = insightButton("Load more", load);
  body.append(list, more);
  async function load() {
    more.hidden = true;
    status.textContent = "Loading insights…";
    try {
      const params = new URLSearchParams();
      if (cursor) params.set("cursor", cursor);
      const page = await requestJson("/analytics/api/insights", params, {signal});
      for (const saved of page.insights) {
        const link = document.createElement("a");
        link.href = (insightKinds[saved.query?.kind]?.path || "/analytics") + "?" + new URLSearchParams({ insight: saved.id });
        link.textContent = saved.name;
        const row = document.createElement("div");
        row.className = "insight-list-row";
        const actions = document.createElement("span");
        actions.className = "insight-alert-actions";
        if (saved.query?.kind !== "retention") actions.append(insightButton("Alerts", () => showInsightAlerts(saved)));
        actions.append(insightButton("API access", () => showInsightAccess(saved)));
        row.append(link, actions);
        list.append(row);
      }
      cursor = page.next_cursor;
      more.hidden = !cursor;
      status.textContent = list.children.length ? "" : "No saved insights in this project.";
    } catch (error) {
      if (!signal.aborted) {
        status.textContent = error.message;
        more.textContent = "Retry";
        more.hidden = false;
      }
    }
  }
  await load();
}

const insightAlertOperators = {
  above: "Above",
  below: "Below",
  increase_percent: "Increases by at least (%)",
  decrease_percent: "Decreases by at least (%)",
};

function insightAlertReading(observation, operator, funnel) {
  if (!observation) return "Waiting for the first evaluation";
  const format = new Intl.NumberFormat(undefined, {maximumSignificantDigits: 8});
  const time = (value) => value.replace("T", " ").slice(0, 16);
  const window = `${time(observation.window.start)} to ${time(observation.window.end)} UTC`;
  const states = {
    clear: "Clear", breached: "Breached", stale_source: "Warehouse data is stale",
    source_unavailable: "Warehouse query unavailable", value_unavailable: "No comparable value for this period",
  };
  const unit = operator.endsWith("_percent") ? "% change" : funnel ? "% conversion" : "";
  const value = observation.value == null ? "" : ` · ${format.format(observation.value)}${unit}`;
  const previous = observation.previous == null || observation.current == null
    ? "" : ` (${format.format(observation.previous)} → ${format.format(observation.current)})`;
  return `${states[observation.state]}${value}${previous} · ${window}`;
}

function insightAlertSelect(form, caption, options, value) {
  const label = document.createElement("label");
  label.textContent = caption;
  const select = document.createElement("select");
  for (const [key, title] of Object.entries(options)) select.add(new Option(title, key));
  select.value = value;
  label.append(select);
  form.append(label);
  return select;
}

async function showInsightAlerts(saved) {
  const { body, status, signal } = insightDialog("Insight alerts");
  const path = "/analytics/api/insights/" + encodeURIComponent(saved.id) + "/alerts";
  const funnel = saved.query?.kind === "funnel";
  const title = document.createElement("p");
  title.textContent = saved.name;
  const content = document.createElement("div");
  content.className = "insight-results";
  body.append(title, content);
  let webhookConfigured = false;

  const request = (suffix, method, payload) => requestJson(path + suffix, null, {
    signal, method,
    ...(payload && { headers: {"content-type": "application/json"}, body: JSON.stringify(payload) }),
  });

  async function showList(message = "") {
    content.replaceChildren();
    status.textContent = "Loading alerts…";
    try {
      const {supported, webhook_configured, rules} = await request("", "GET");
      if (signal.aborted) return;
      webhookConfigured = webhook_configured;
      status.textContent = message;
      if (!supported) {
        status.textContent = "Alerts are unavailable for this insight type.";
        return;
      }
      if (!webhookConfigured) {
        const missing = document.createElement("p");
        missing.textContent = "Configure the deployment webhook to send notifications.";
        content.append(missing);
      }
      const actions = document.createElement("div");
      actions.className = "insight-alert-actions";
      if (document.documentElement.dataset.adminRole !== "viewer") actions.append(insightButton("New alert", () => showEditor()));
      actions.append(insightButton("Refresh alerts", () => showList()));
      content.append(actions);
      if (!rules.length) status.textContent = message || "This insight has no alerts.";
      for (const rule of rules) content.append(showRule(rule));
    } catch (error) {
      if (signal.aborted) return;
      status.textContent = error.message;
      content.append(insightButton("Retry", () => showList()));
    }
  }

  function showRule(rule) {
    const entry = document.createElement("section");
    entry.className = "insight-alert-rule";
    const title = document.createElement("strong");
    title.textContent = rule.spec.name;
    const condition = document.createElement("p");
    condition.textContent = `${rule.spec.enabled ? "Enabled" : "Paused"} · ${rule.spec.period === "hour" ? "Hourly" : "Daily"} · ${insightAlertOperators[rule.spec.operator]} ${rule.spec.threshold}`;
    const reading = document.createElement("p");
    reading.textContent = insightAlertReading(rule.observation, rule.spec.operator, funnel);
    const actions = document.createElement("div");
    actions.className = "insight-alert-actions";
    const edit = insightButton("Edit", () => showEditor(rule));
    const remove = insightButton("Delete", () => {
      const confirm = insightButton("Delete alert", async () => {
        confirm.disabled = true;
        try {
          await request("/" + rule.id, "DELETE", {revision: rule.revision});
          if (!signal.aborted) await showList("Alert deleted.");
        } catch (error) {
          if (!signal.aborted) {
            status.textContent = error.message;
            confirm.disabled = false;
          }
        }
      });
      actions.replaceChildren(confirm, insightButton("Cancel", () => actions.replaceChildren(edit, remove)));
      confirm.focus();
    });
    if (document.documentElement.dataset.adminRole !== "viewer") actions.append(edit, remove);
    entry.append(title, condition, reading);
    if (rule.pending_deliveries) {
      const delivery = document.createElement("p");
      delivery.textContent = `${rule.pending_deliveries} notification${rule.pending_deliveries === 1 ? "" : "s"} pending` +
        (rule.retry_at ? ` · Retry after ${new Date(rule.retry_at).toLocaleString()}` : "");
      entry.append(delivery);
    } else if (rule.last_delivered_at) {
      const delivery = document.createElement("p");
      delivery.textContent = `Last sent ${new Date(rule.last_delivered_at).toLocaleString()}`;
      entry.append(delivery);
    }
    entry.append(actions);
    return entry;
  }

  function showEditor(rule) {
    const spec = rule?.spec;
    const form = document.createElement("form");
    const name = insightTextField(form, "Alert name", "name", spec?.name || "");
    name.required = true;
    name.maxLength = 120;
    const period = insightAlertSelect(form, "Completed UTC period", {hour:"Hour", day:"Day"}, spec?.period || "day");
    const operator = insightAlertSelect(form, "Condition", insightAlertOperators, spec?.operator || "below");
    const threshold = insightTextField(form, funnel ? "Threshold (%)" : "Threshold", "threshold", spec?.threshold ?? "");
    threshold.type = "number";
    threshold.step = "any";
    threshold.required = true;
    const enabled = document.createElement("input");
    enabled.type = "checkbox";
    enabled.checked = spec?.enabled ?? webhookConfigured;
    const enableLabel = document.createElement("label");
    enableLabel.className = "insight-toggle";
    enableLabel.append(enabled, "Send notifications");
    form.append(enableLabel);
    const reading = document.createElement("p");
    reading.setAttribute("role", "status");
    const actions = document.createElement("div");
    actions.className = "insight-alert-actions";
    form.append(actions, reading);
    const save = insightSubmit(actions, "Save alert");
    const test = insightButton("Test condition", () => run(true));
    const cancel = insightButton("Back to alerts", () => showList());
    actions.append(test, cancel);
    status.textContent = webhookConfigured ? "" : "Configure the deployment webhook to enable notifications.";
    content.replaceChildren(form);
    name.focus();

    function syncForm() {
      threshold.setCustomValidity(operator.value.endsWith("_percent") && threshold.valueAsNumber <= 0
        ? "Use a positive percentage." : "");
      save.disabled = enabled.checked && !webhookConfigured;
    }
    syncForm();
    form.addEventListener("input", () => { reading.textContent = ""; syncForm(); });
    form.addEventListener("submit", (event) => { event.preventDefault(); run(false); });

    async function run(preview) {
      if (!form.reportValidity()) return;
      const draft = {name:name.value, period:period.value, operator:operator.value, threshold:threshold.valueAsNumber, enabled:enabled.checked};
      for (const control of form.elements) control.disabled = true;
      reading.textContent = preview ? "Testing the condition…" : "Saving alert…";
      try {
        if (preview) {
          const observation = await request("/test", "POST", draft);
          if (!signal.aborted) reading.textContent = insightAlertReading(observation, draft.operator, funnel);
          return;
        }
        if (rule) await request("/" + rule.id, "PUT", {revision:rule.revision, spec:draft});
        else await request("", "POST", draft);
        if (!signal.aborted) await showList("Alert saved.");
      } catch (error) {
        if (!signal.aborted) reading.textContent = error.message;
      } finally {
        for (const control of form.elements) control.disabled = false;
        syncForm();
      }
    }
  }

  await showList();
}

async function showInsightAccess(saved) {
  const { body, status, signal } = insightDialog("Insight API access");
  const path = "/analytics/api/insights/" + encodeURIComponent(saved.id) + "/access";
  const description = document.createElement("p");
  description.textContent = saved.name + " · Read-only results. Callers can override the date range.";
  const actions = document.createElement("div");
  body.append(description, actions);
  const run = async (method) => {
    for (const button of actions.querySelectorAll("button")) button.disabled = true;
    try {
      const response = await requestJson(path, null, {method, signal});
      if (signal.aborted) return;
      actions.replaceChildren();
      if (response.token) {
        const command = document.createElement("textarea");
        command.readOnly = true;
        command.rows = 3;
        command.setAttribute("aria-label", "Example API request");
        command.value = "curl --fail -H 'Authorization: Bearer " + response.token + "' '" +
          new URL(response.endpoint, location.origin).href + "'";
        const copy = insightButton("Copy request", async () => {
          try {
            await navigator.clipboard.writeText(command.value);
            status.textContent = "Request copied.";
          } catch {
            command.focus();
            command.select();
            status.textContent = "Copy the selected request.";
          }
        });
        actions.append(command, copy);
        status.textContent = "Copy this token before closing.";
      } else {
        status.textContent = response.enabled ? "API access is enabled." : "API access is off.";
      }
      if (document.documentElement.dataset.adminRole === "viewer") return;
      if (response.token || response.enabled) {
        actions.append(insightButton("Revoke token", () => run("DELETE")));
      } else {
        actions.append(insightButton("Create token", () => run("POST")));
      }
    } catch (error) {
      if (signal.aborted) return;
      status.textContent = error.message;
      actions.replaceChildren(insightButton("Reload access status", () => run("GET")));
    }
  };
  await run("GET");
}

function renderInsightError(error) {
  const box = document.createElement("section");
  box.className = "error";
  box.setAttribute("role", "alert");
  const title = document.createElement("strong");
  title.textContent = "Analytics unavailable";
  const message = document.createElement("span");
  message.textContent = error?.message || "The query service did not return chart data.";
  box.append(title, message, insightButton("Check connections", showInsightReadiness),
    insightButton("Retry analytics", () => requestAnalyticsSearch()));
  const wrap = els.player.querySelector(".chart-overview");
  wrap.replaceChildren(renderAnalyticsToolbar(), box);
  delete wrap.dataset.query;
}

async function showInsightReadiness() {
  const { body, status, signal } = insightDialog("Connection status");
  status.textContent = "Checking the pipeline and query services…";
  try {
    const health = await requestJson("/analytics/api/readiness", null, {signal});
    const list = document.createElement("dl");
    list.className = "insight-results";
    for (const check of health.checks) {
      const row = document.createElement("div");
      const title = document.createElement("dt");
      title.textContent = `${check.name} · ${check.status}`;
      const detail = document.createElement("dd");
      detail.textContent = check.detail;
      if (check.last_seen) detail.append(` Last seen ${new Date(check.last_seen).toLocaleString()}.`);
      row.append(title, detail);
      list.append(row);
    }
    body.append(list);
    status.textContent = "";
  } catch (error) {
    if (!signal.aborted) status.textContent = error.message;
  }
}

function insightMeasure(value, metric) {
  const label = new Intl.NumberFormat(undefined, {maximumFractionDigits: 2}).format(value);
  return metric === "sessions.average_session_seconds" ? label + " s" : label;
}

function insightBucketDate(label) {
  if (/^\d{4}-\d\d-\d\d$/.test(label)) return new Date(label + "T00:00:00Z");
  return new Date(/(?:Z|[+-]\d\d:\d\d)$/i.test(label) ? label : label + "Z");
}

function insightBucketEnd(start, grain) {
  const end = new Date(start);
  if (grain === "month") end.setUTCMonth(end.getUTCMonth() + 1);
  else if (grain === "hour") end.setUTCHours(end.getUTCHours() + 1);
  else end.setUTCDate(end.getUTCDate() + (grain === "week" ? 7 : 1));
  return end;
}

function insightPartialBucket(bucket, grain) {
  const start = insightBucketDate(bucket);
  const end = insightBucketEnd(start, grain);
  const from = dateFromInput(els.dateFrom.value);
  const to = dateFromInput(els.dateTo.value);
  return Boolean((from && from > start) || (to && to < end) || end.getTime() > Date.now());
}

function appendInsightPoints(svg, series, focus, xAt, yAt) {
  for (const [index, point] of series.entries()) {
    const dot = document.createElementNS("http://www.w3.org/2000/svg", "circle");
    const partial = insightPartialBucket(point.bucket, focus?.granularity);
    const label = `${point.bucket} UTC · ${focus.metric_label}: ${insightMeasure(point.focused_value, focus.metric)}${partial ? " (partial period)" : ""}`;
    const title = document.createElementNS(svg.namespaceURI, "title");
    title.textContent = label;
    dot.append(title);
    dot.setAttribute("class", "insight-point");
    dot.setAttribute("cx", xAt(index));
    dot.setAttribute("cy", yAt(point.focused_value));
    dot.setAttribute("r", series.length > 90 ? 2 : 4);
    dot.setAttribute("stroke", "var(--series)");
    dot.setAttribute("stroke-width", "2");
    dot.setAttribute("fill", partial ? "var(--surface)" : "var(--series)");
    dot.setAttribute("role", "button");
    dot.setAttribute("aria-label", "Explore " + label);
    dot.setAttribute("tabindex", index === 0 ? "0" : "-1");
    const open = () => showInsightContributors({point});
    dot.addEventListener("click", open);
    dot.addEventListener("keydown", event => {
      if (event.key === "Enter" || event.key === " ") {
        event.preventDefault();
        open();
      } else if (["ArrowRight", "ArrowLeft", "Home", "End"].includes(event.key)) {
        event.preventDefault();
        const dots = svg.querySelectorAll(".insight-point");
        const target = event.key === "Home" ? 0 : event.key === "End" ? dots.length - 1
          : Math.max(0, Math.min(dots.length - 1, index + (event.key === "ArrowRight" ? 1 : -1)));
        dot.setAttribute("tabindex", "-1");
        dots[target].setAttribute("tabindex", "0");
        dots[target].focus();
      }
    });
    svg.append(dot);
  }
}

async function showInsightContributors({point, breakdown, row, query, label} = {}) {
  const params = query ? new URLSearchParams(query) : paramsFromForm({mode: "overview"});
  params.set("panel", "contributors");
  if (point) {
    const start = insightBucketDate(point.bucket);
    const end = insightBucketEnd(start, params.get("granularity") || "day");
    params.set("bucket_from", start.toISOString());
    params.set("bucket_to", end.toISOString());
  } else if (breakdown?.dimension.startsWith("property:")) {
    params.set("breakdown_property", breakdown.dimension.slice("property:".length));
    params.set("breakdown_value", row.label);
  } else if (breakdown) {
    const filters = JSON.parse(params.get("semantic_filters") || "{}");
    filters[`${breakdown.model}.${breakdown.dimension}`] = [row.label];
    params.set("semantic_filters", JSON.stringify(filters));
  }
  const { body, status, signal } = insightDialog("Contributing people and sessions");
  const subtitle = document.createElement("p");
  subtitle.textContent = point ? point.bucket + " UTC"
    : breakdown ? breakdown.title + " · " + row.label : label || insightQueryLabel() + " · " + analyticsDateRangeText();
  const list = document.createElement("div");
  list.className = "insight-results";
  body.append(subtitle);
  const period = document.createElement("select");
  const start = Date.parse(params.get("date_from"));
  const end = Date.parse(params.get("date_to"));
  if (params.get("compare_previous") === "true" && end > start) {
    period.setAttribute("aria-label", "Contribution period");
    period.append(new Option("Current period", "current"), new Option("Previous period", "previous"));
    body.append(period);
  }
  body.append(list);
  let generation = 0;
  const load = async () => {
    const selection = ++generation;
    const range = new URLSearchParams(params);
    if (period.value === "previous") {
      for (const bound of ["date_from", "date_to", "bucket_from", "bucket_to"]) {
        if (range.has(bound)) range.set(bound, new Date(Date.parse(range.get(bound)) - (end - start)).toISOString());
      }
    }
    if (point) {
      const from = Math.max(Date.parse(range.get("bucket_from")), Date.parse(range.get("date_from")) || -Infinity);
      const until = Math.min(Date.parse(range.get("bucket_to")), Date.parse(range.get("date_to")) || Infinity);
      subtitle.textContent = `${new Date(from).toISOString().slice(0,16).replace("T"," ")} – ${new Date(until).toISOString().slice(0,16).replace("T"," ")} UTC`;
    }
    list.replaceChildren();
    status.textContent = "Loading contributors…";
    try {
      const response = await requestJson("/analytics/api/charts", range, {signal});
      if (selection !== generation || signal.aborted) return;
      for (const item of response.contributors || []) list.append(insightContributorRow(item));
      status.textContent = response.has_more ? `Showing ${list.children.length} contributors. Narrow the range to see more.`
        : list.children.length ? "" : "No contributors in this selection.";
    } catch (error) {
      if (!signal.aborted && selection === generation) status.textContent = error.message;
    }
  };
  period.addEventListener("change", load);
  await load();
}

function insightContributorRow(item) {
  const entry = document.createElement("div");
  entry.className = "insight-list-row";
  const name = document.createElement("a");
  name.href = "/replay?" + new URLSearchParams({ mode: "person", distinct_id: item.distinct_id });
  name.textContent = item.distinct_id;
  if (item.identity_id && item.identity_id !== item.distinct_id) {
    const actor = document.createElement("div");
    const identity = document.createElement("strong");
    identity.textContent = item.identity_id;
    name.textContent = "Activity for " + item.distinct_id;
    actor.append(identity, document.createElement("br"), name);
    entry.append(actor);
  } else {
    entry.append(name);
  }
  if (item.session_id) {
    const replay = document.createElement("a");
    const target = new URLSearchParams({ session_id: item.session_id });
    if (item.created_at) target.set("event_at", item.created_at);
    replay.href = "/replay?" + target;
    replay.textContent = item.event ? "View session · " + item.event : "View session";
    entry.append(replay);
  }
  return entry;
}
