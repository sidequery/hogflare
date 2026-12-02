(() => {
  const maxSteps = 10;
  const maxWindowHours = 24 * 90;
  const pageSize = 50;
  const countFormat = new Intl.NumberFormat();
  const rateFormat = new Intl.NumberFormat(undefined, {style: "percent", maximumFractionDigits: 1});
  const dialogs = new WeakMap();

  function element(tag, text, className) {
    const node = document.createElement(tag);
    if (text != null) node.textContent = text;
    if (className) node.className = className;
    return node;
  }

  function button(text, action, className = "pf-button") {
    const control = element("button", text, className);
    control.type = "button";
    control.addEventListener("click", action);
    return control;
  }

  function field(text, control) {
    const label = element("label", text, "pf-field");
    label.append(control);
    return label;
  }

  function input(name, value, placeholder, maxLength) {
    const control = element("input");
    control.dataset.field = name;
    control.value = value ?? "";
    control.placeholder = placeholder;
    control.maxLength = maxLength;
    return control;
  }

  function addStyles() {
    if (document.getElementById("product-funnel-styles")) return;
    const styles = element("style", `
      .pf-editor,.pf-result,.pf-tile,.pf-dialog { --pf-ink:#292824; --pf-muted:#67665f; --pf-line:#e8e5df; --pf-surface:#fff; --pf-accent:var(--series,#6254d8); --pf-tint:#efedfb; color:var(--pf-ink); min-width:0; }
      .pf-editor,.pf-result { display:grid; gap:16px; }
      .pf-editor-content,.pf-section { display:grid; gap:12px; min-width:0; }
      .pf-editor-steps { display:grid; gap:8px; }
      .pf-step-editor { border:1px solid var(--pf-line); border-radius:7px; padding:10px; display:grid; gap:8px; }
      .pf-editor-line,.pf-options { display:flex; align-items:end; gap:8px; flex-wrap:wrap; }
      .pf-editor-line .pf-field,.pf-options .pf-field { flex:1 1 120px; }
      .pf-editor-line[hidden] { display:none; }
      .pf-field { display:grid; gap:4px; font-size:12px; font-weight:600; min-width:0; }
      .pf-field input,.pf-field select { box-sizing:border-box; width:100%; min-width:0; min-height:34px; border:1px solid #dcd9d2; border-radius:5px; background:var(--pf-surface); color:inherit; font:inherit; font-weight:400; padding:5px 8px; margin:0; }
      .pf-button,.pf-inline { min-height:32px; max-width:100%; border:1px solid #dcd9d2; border-radius:5px; padding:4px 9px; background:var(--pf-surface); color:inherit; font:inherit; font-size:12px; cursor:pointer; }
      .pf-inline { border-color:transparent; padding:2px 4px; background:transparent; color:#5145b4; text-decoration:underline; text-underline-offset:3px; }
      .pf-inline:disabled,.pf-button:disabled { opacity:.55; cursor:default; }
      :is(.pf-button,.pf-inline,.pf-field input,.pf-field select,.pf-result summary,.pf-dialog a):focus-visible { outline:2px solid var(--pf-accent); outline-offset:2px; }
      .pf-card { padding:16px; background:var(--pf-surface); border:1px solid var(--pf-line); border-radius:8px; }
      .pf-header,.pf-dialog-header { display:flex; justify-content:space-between; align-items:center; gap:8px; flex-wrap:wrap; }
      .pf-title,.pf-dialog h2 { font-size:15px; line-height:1.2; margin:0; color:inherit; }
      .pf-note { margin:0; color:var(--pf-muted); font-size:12px; line-height:1.5; }
      .pf-hero { display:flex; gap:8px 14px; align-items:baseline; flex-wrap:wrap; }
      .pf-rate { font-size:32px; font-weight:700; letter-spacing:-.045em; line-height:1.1; }
      .pf-step-list { list-style:none; margin:0; padding:0; display:grid; gap:12px; }
      .pf-step-row { display:grid; gap:6px; }
      .pf-step-label { display:flex; align-items:baseline; justify-content:space-between; flex-wrap:wrap; gap:2px 10px; font-size:13px; }
      .pf-event { overflow-wrap:anywhere; }
      .pf-step-counts { font-variant-numeric:tabular-nums; white-space:nowrap; }
      .pf-track { height:9px; overflow:hidden; border-radius:3px; background:var(--pf-tint); }
      .pf-fill { display:block; height:100%; border-radius:3px; background:var(--pf-accent); }
      .pf-tile .pf-step-list { gap:8px; }
      .pf-tile .pf-track { height:5px; }
      .pf-tile .pf-step-label { font-size:12px; }
      .pf-trend { display:block; width:100%; height:auto; max-height:210px; overflow:visible; }
      .pf-chart-range { display:flex; justify-content:space-between; gap:4px; color:var(--pf-muted); font-size:11px; }
      .pf-data { min-width:0; }
      .pf-data > summary { margin-bottom:7px; color:#5145b4; font-size:12px; cursor:pointer; }
      .pf-table-scroll { overflow:auto; max-height:300px; }
      .pf-table { border-collapse:collapse; width:100%; font-size:12px; font-variant-numeric:tabular-nums; }
      .pf-table th,.pf-table td { border-bottom:1px solid var(--pf-line); padding:7px 9px; text-align:right; }
      .pf-table th:first-child { text-align:left; overflow-wrap:anywhere; }
      .pf-table thead th { position:sticky; top:0; z-index:1; background:var(--pf-surface); white-space:nowrap; }
      .pf-dialog { box-sizing:border-box; width:min(620px,calc(100% - 28px)); max-height:min(660px,90vh); padding:16px; border:1px solid var(--pf-line); border-radius:9px; background:var(--pf-surface); }
      .pf-dialog::backdrop { background:#22212a65; }
      .pf-dialog-grid { display:grid; gap:12px; }
      .pf-dialog a { color:#5145b4; overflow-wrap:anywhere; }
      .pf-people { margin:0; list-style:none; padding:0; display:grid; gap:0; }
      .pf-person { border-top:1px solid var(--pf-line); padding:8px 0; display:flex; align-items:center; justify-content:space-between; flex-wrap:wrap; gap:4px 12px; font-size:13px; }
      .pf-person time { font-size:12px; color:var(--pf-muted); }
      .pf-pager { display:flex; flex-wrap:wrap; align-items:center; justify-content:flex-end; gap:6px; }
    `);
    styles.id = "product-funnel-styles";
    document.head.append(styles);
  }

  function defaultDefinition() {
    return {steps: [{event: ""}, {event: ""}], window_hours: 24, granularity: "day"};
  }

  function editor(container, definition = defaultDefinition()) {
    addStyles();
    const root = element("div", null, "pf-editor");
    const stepList = element("div", null, "pf-editor-steps");
    const changed = () => root.dispatchEvent(new Event("input", {bubbles: true}));
    const add = button("Add step", () => {
      appendStep({}).focus();
      changed();
    });
    const width = input("window_hours", definition.window_hours ?? 24, "24", 4);
    width.type = "number";
    width.min = "1";
    width.max = String(maxWindowHours);
    width.step = "1";
    const grain = element("select");
    grain.dataset.field = "granularity";
    for (const [label, value] of [["Day", "day"], ["Week", "week"], ["Month", "month"]]) grain.append(new Option(label, value));
    grain.value = definition.granularity ?? "day";
    const options = element("div", null, "pf-options");
    options.append(field("Conversion window (hours)", width), field("Trend interval", grain),
      field("Break down by entry property", input("breakdown_property", definition.breakdown_property, "e.g. plan", 255)));
    const edit = element("div", null, "pf-editor-content");
    edit.append(stepList, add, options);
    root.append(edit);
    container.replaceChildren(root);

    function updateLabels() {
      for (const [index, step] of [...stepList.children].entries()) {
        const number = index + 1;
        step.querySelector('[data-field="event"]').setAttribute("aria-label", `Step ${number} event`);
        step.querySelector(".pf-event-label").firstChild.nodeValue = `Step ${number} event`;
        step.querySelector('[data-field="property_key"]').setAttribute("aria-label", `Step ${number} property name`);
        step.querySelector('[data-field="property_value"]').setAttribute("aria-label", `Step ${number} property equals`);
        step.querySelector(".pf-filter-toggle").setAttribute("aria-label", `Property filter for step ${number}`);
        const remove = step.querySelector(".pf-remove-step");
        remove.setAttribute("aria-label", `Remove step ${number}`);
        remove.disabled = stepList.children.length <= 2;
      }
      add.disabled = stepList.children.length >= maxSteps;
    }

    function appendStep(step) {
      const row = element("div", null, "pf-step-editor");
      const line = element("div", null, "pf-editor-line");
      const details = element("div", null, "pf-editor-line");
      const event = input("event", step.event, "Event name", 255);
      const key = input("property_key", step.property_key, "e.g. plan", 255);
      const value = input("property_value", step.property_value, "e.g. pro", 1024);
      const eventLabel = field("Event", event);
      eventLabel.classList.add("pf-event-label");
      const filter = button("Filter", () => {
        details.hidden = !details.hidden;
        filter.setAttribute("aria-expanded", String(!details.hidden));
        if (!details.hidden) key.focus();
      }, "pf-button pf-filter-toggle");
      const remove = button("Remove", () => {
        const next = row.nextElementSibling || row.previousElementSibling;
        row.remove();
        updateLabels();
        next.querySelector('[data-field="event"]').focus();
        changed();
      }, "pf-button pf-remove-step");
      details.hidden = step.property_key == null;
      filter.setAttribute("aria-expanded", String(!details.hidden));
      details.append(field("Property name", key), field("Equals", value), button("Clear filter", () => {
        key.value = value.value = "";
        details.hidden = true;
        filter.setAttribute("aria-expanded", "false");
        filter.focus();
        changed();
      }));
      line.append(eventLabel, filter, remove);
      row.append(line, details);
      stepList.append(row);
      updateLabels();
      return event;
    }

    for (const step of definition.steps || defaultDefinition().steps) appendStep(step);
  }

  function read(container) {
    const value = (root, name) => root.querySelector(`[data-field="${name}"]`).value;
    const fields = [...container.querySelectorAll(".pf-step-editor")];
    if (fields.length < 2 || fields.length > maxSteps) throw new Error("Choose between 2 and 10 events.");
    const steps = fields.map((row, index) => {
      const event = value(row, "event");
      const property = value(row, "property_key");
      const equals = value(row, "property_value");
      if (!event.trim()) throw new Error(`Enter an event for step ${index + 1}.`);
      if (!property.trim() && equals) throw new Error(`Enter a property name for step ${index + 1}.`);
      return property.trim() ? {event, property_key: property, property_value: equals} : {event};
    });
    const windowHours = Number(value(container, "window_hours"));
    if (!Number.isInteger(windowHours) || windowHours < 1 || windowHours > maxWindowHours) {
      throw new Error("Enter a conversion window from 1 to 2160 hours.");
    }
    const granularity = value(container, "granularity");
    const breakdown = value(container, "breakdown_property");
    return {steps, window_hours: windowHours, granularity, ...(breakdown.trim() ? {breakdown_property: breakdown} : {})};
  }

  function rate(value) {
    return value == null ? "—" : rateFormat.format(value);
  }

  function summary(result) {
    const people = countFormat.format(result.entered);
    const pending = result.pending ? ` · ${countFormat.format(result.pending)} still in progress` : "";
    if (!result.entered) return (result.pending ? "No mature entrants yet" : "No funnel entrants") + pending;
    return `${rate(result.conversion_rate)} converted · ${countFormat.format(result.converted)} of ${people} people${pending}`;
  }

  function stepList(steps, group, open, compact) {
    const list = element("ol", null, "pf-step-list");
    for (const step of steps) {
      const row = element("li", null, "pf-step-row");
      const label = element("div", null, "pf-step-label");
      const name = element("strong", step.event, "pf-event");
      const counts = element("span", null, "pf-step-counts");
      const reached = countFormat.format(step.reached);
      if (open && step.reached) {
        const reach = button(`${reached} reached`, () => open(step, "reached", group), "pf-inline");
        reach.setAttribute("aria-label", `${reached} reached ${step.event}, step ${step.step}`);
        counts.append(reach);
      } else counts.append(compact ? reached : `${reached} reached`);
      if (!compact && step.step > 1) {
        const dropped = countFormat.format(step.dropped);
        counts.append(" · ");
        if (open && step.dropped) {
          const drop = button(`${dropped} dropped`, () => open(step, "dropped", group), "pf-inline");
          drop.setAttribute("aria-label", `${dropped} dropped before ${step.event}, step ${step.step}`);
          counts.append(drop);
        } else counts.append(`${dropped} dropped`);
      }
      label.append(name, counts);
      const track = element("div", null, "pf-track");
      const fill = element("span", null, "pf-fill");
      track.setAttribute("aria-hidden", "true");
      fill.style.width = (steps[0].reached ? step.reached / steps[0].reached * 100 : 0) + "%";
      track.append(fill);
      row.append(label, track);
      list.append(row);
    }
    return list;
  }

  function svgNode(tag, attrs, text) {
    const node = document.createElementNS("http://www.w3.org/2000/svg", tag);
    for (const [key, value] of Object.entries(attrs)) node.setAttribute(key, value);
    if (text) node.textContent = text;
    return node;
  }

  function trendChart(series) {
    const svg = svgNode("svg", {class: "pf-trend", viewBox: "0 0 560 130", role: "img", "aria-label": "Funnel conversion rate by entry date"});
    for (const [label, y] of [["100%", 12], ["50%", 65], ["0%", 118]]) {
      svg.append(svgNode("text", {x: 0, y: y + 4, fill: "var(--pf-muted)", "font-size": 12}, label));
      svg.append(svgNode("line", {x1: 40, x2: 553, y1: y, y2: y, stroke: "var(--pf-line)", "stroke-width": 1}));
    }
    const segments = [];
    const markers = [];
    let line = [];
    for (const [index, row] of series.entries()) {
      if (row.conversion_rate == null) {
        if (line.length) segments.push(line);
        line = [];
        continue;
      }
      const x = series.length === 1 ? 296 : 40 + index / (series.length - 1) * 513;
      const y = 118 - row.conversion_rate * 106;
      line.push(`${x},${y}`);
      if (series.length <= 90 || row.pending) markers.push(svgNode("circle", {cx: x, cy: y, r: 3,
        fill: row.pending ? "var(--pf-surface)" : "var(--pf-accent)", stroke: "var(--pf-accent)", "stroke-width": 1.5}));
    }
    if (line.length) segments.push(line);
    for (const points of segments) {
      if (points.length === 1 && series.length > 90) {
        const [cx, cy] = points[0].split(",");
        svg.append(svgNode("circle", {cx, cy, r: 2, fill: "var(--pf-accent)"}));
      } else {
        svg.append(svgNode("polyline", {points: points.join(" "), fill: "none", stroke: "var(--pf-accent)",
          "stroke-width": 2, "vector-effect": "non-scaling-stroke"}));
      }
    }
    svg.append(...markers);
    return svg;
  }

  function table(headers) {
    const scroll = element("div", null, "pf-table-scroll");
    const layout = element("table", null, "pf-table");
    const header = layout.createTHead().insertRow();
    for (const name of headers) {
      const heading = element("th", name);
      heading.scope = "col";
      header.append(heading);
    }
    const body = layout.createTBody();
    scroll.append(layout);
    return {scroll, body};
  }

  function resultLine(body, row, label, finalStep, group, open) {
    const line = body.insertRow();
    const title = element("th", label);
    title.scope = "row";
    line.append(title);
    for (const [value, step] of [[row.entered, 1], [row.converted, finalStep]]) {
      const cell = line.insertCell();
      if (open && value) {
        const link = button(countFormat.format(value), () => open({step}, "reached", group), "pf-inline");
        link.setAttribute("aria-label", `${countFormat.format(value)} ${step === 1 ? "entered" : "converted"} · ${label}`);
        cell.append(link);
      } else cell.textContent = countFormat.format(value);
    }
    line.insertCell().textContent = rate(row.conversion_rate);
    line.insertCell().textContent = countFormat.format(row.pending);
  }

  function trend(result, open) {
    const section = element("section", null, "pf-section pf-card");
    section.append(element("h3", "Conversion by entry date", "pf-title"));
    const series = result.series || [];
    if (!series.length) return section;
    if (series.some(row => row.conversion_rate != null)) section.append(trendChart(series));
    else section.append(element("p", "Conversion appears once entrants have had the full window.", "pf-note"));
    const range = element("div", null, "pf-chart-range");
    range.append(element("time", series[0].bucket));
    if (series.length > 1) range.append(element("time", series.at(-1).bucket));
    section.append(range);
    const details = element("details", null, "pf-data");
    details.append(element("summary", `View ${result.granularity === "day" ? "daily" : result.granularity === "week" ? "weekly" : "monthly"} data`));
    details.addEventListener("toggle", () => {
      if (!details.open || details.children.length > 1) return;
      const {scroll, body} = table(["Entry date (UTC)", "Entered", "Converted", "Conversion", "In progress"]);
      for (const row of series) resultLine(body, row, row.bucket, result.steps.length, {bucket: row.bucket, label: row.bucket}, open);
      details.append(scroll);
    });
    section.append(details);
    return section;
  }

  function contributorRow(item) {
    const row = element("li", null, "pf-person");
    const identity = element(item.distinct_id ? "a" : "span", item.distinct_id || item.identity_id);
    if (item.distinct_id) identity.href = "/replay?" + new URLSearchParams({mode: "person", distinct_id: item.distinct_id});
    const timestamp = element("time", item.created_at.replace("T", " ").replace(/(?:\+00:00|Z)$/, " UTC"));
    timestamp.dateTime = item.created_at;
    const evidence = element("div");
    if (item.replay_url && item.session_id) {
      const replay = element("a", `View session · ${item.event}`);
      replay.href = "/replay?" + new URLSearchParams({session_id: item.session_id, event_at: item.created_at});
      evidence.append(replay, " · ");
    } else evidence.append(`${item.event} · `);
    evidence.append(timestamp);
    row.append(identity, evidence);
    return row;
  }

  function showContributors(container, result, context, step, cohort, group) {
    dialogs.get(container)?.close();
    const dialog = element("dialog", null, "pf-dialog");
    dialog.setAttribute("aria-label", "Funnel contributors");
    const layout = element("div", null, "pf-dialog-grid");
    const header = element("div", null, "pf-dialog-header");
    const title = element("h2", "Funnel contributors");
    const close = button("Close", () => dialog.close());
    const target = result.steps[step.step - 1].event;
    const subtitle = element("p", `${cohort === "dropped" ? "Dropped before" : "Reached"} ${target}${group?.label ? " · " + group.label : ""}`, "pf-note");
    const status = element("p", null, "pf-note");
    status.setAttribute("role", "status");
    const people = element("ul", null, "pf-people");
    const pager = element("div", null, "pf-pager");
    let offset = 0;
    let nextOffset = null;
    const previous = button("Previous page", () => load(Math.max(0, offset - pageSize)));
    const next = button("Next page", () => load(nextOffset));
    const retry = button("Retry", () => load(offset));
    retry.hidden = true;
    pager.append(retry, previous, next);
    header.append(title, close);
    layout.append(header, subtitle, status, people, pager);
    if (context.saveCohort) {
      const form = element("form", null, "pf-options");
      form.setAttribute("data-requires-publisher", "");
      const name = input("cohort_name", "", "e.g. Checkout drop-offs", 120);
      name.required = true;
      const save = element("button", "Save cohort", "pf-button");
      const feedback = element("p", "", "pf-note");
      feedback.setAttribute("aria-live", "polite");
      form.append(field("Cohort name", name), save);
      layout.append(form, feedback);
      form.addEventListener("submit", async event => {
        event.preventDefault();
        save.disabled = true;
        try {
          const {cohort: saved} = await context.saveCohort(name.value.trim(), {step: step.step, cohort,
            ...(group?.bucket && {bucket: group.bucket}), ...(group?.value && {breakdown_value: group.value})});
          const params = new URLSearchParams({cohort_id: saved.id});
          const retention = element("a", "Use in retention");
          retention.href = "/analytics/retention?" + params;
          const recordings = element("a", "View recordings");
          recordings.href = "/replay?" + params;
          feedback.replaceChildren(document.createTextNode(saved.name + " saved. "), retention, " · ", recordings);
          form.remove();
        } catch (error) { feedback.textContent = error.message; save.disabled = false; }
      });
    }
    dialog.append(layout);
    document.body.append(dialog);
    dialogs.set(container, dialog);
    dialog.addEventListener("close", () => dialog.remove(), {once: true});
    dialog.showModal();
    load(0);

    async function load(wanted) {
      offset = wanted;
      status.textContent = "Loading contributors…";
      people.replaceChildren();
      retry.hidden = true;
      previous.disabled = next.disabled = true;
      try {
        const response = await context.contributors({step: step.step, cohort, offset, limit: pageSize,
          as_of: result.as_of, ...(group?.bucket ? {bucket: group.bucket} : {}),
          ...(group?.value ? {breakdown_value: group.value} : {})});
        if (!dialog.open) return;
        const items = response.contributors || [];
        for (const item of items) people.append(contributorRow(item));
        nextOffset = response.next_offset;
        status.textContent = items.length ? `${countFormat.format(offset + 1)}–${countFormat.format(offset + items.length)} of ${countFormat.format(response.total)} people`
          : "No contributors on this page.";
        previous.disabled = offset === 0;
        next.disabled = nextOffset == null;
      } catch (error) {
        if (!dialog.open) return;
        status.textContent = error.message;
        previous.disabled = offset === 0;
        retry.hidden = false;
      }
    }
  }

  function render(container, result, context = {}) {
    addStyles();
    dialogs.get(container)?.close();
    const root = element("div", null, "pf-result");
    const open = context.contributors ? (step, cohort, group) => showContributors(container, result, context, step, cohort, group) : null;
    const stages = element("section", null, "pf-section pf-card");
    const header = element("div", null, "pf-header");
    header.append(element("h3", "Funnel conversion", "pf-title"));
    const hero = element("div", null, "pf-hero");
    const conversion = element("strong", null, "pf-rate");
    const description = element("span", null, "pf-note");
    hero.append(conversion, description);
    const note = element("p", `People enter at their first matching event. Each entrant gets ${result.window_hours} ${result.window_hours === 1 ? "hour" : "hours"} to finish.`, "pf-note");
    const bars = element("div");
    const show = (selected, group) => {
      conversion.textContent = rate(selected.conversion_rate);
      const pending = selected.pending ? ` · ${countFormat.format(selected.pending)} still in progress` : "";
      description.textContent = selected.entered
        ? `${countFormat.format(selected.converted)} of ${countFormat.format(selected.entered)} people finished${pending}`
        : (selected.pending ? "No mature entrants yet" : "No funnel entrants") + pending;
      bars.replaceChildren(stepList(selected.steps, group, open, false));
    };
    const segments = result.breakdowns || [];
    if (segments.length) {
      const filter = element("select");
      filter.append(new Option("All people", ""));
      for (const group of segments) filter.append(new Option(group.label, group.value));
      filter.addEventListener("change", () => {
        const group = segments.find(row => row.value === filter.value);
        show(group || result, group);
      });
      header.append(field(`Filter by ${result.breakdown_property}`, filter));
    }
    show(result);
    stages.append(header, hero, note, bars);
    root.append(stages, trend(result, open));
    if (segments.length) {
      const section = element("section", null, "pf-section pf-card");
      section.append(element("h3", `Breakdown by ${result.breakdown_property}`, "pf-title"));
      const {scroll, body} = table([result.breakdown_property, "Entered", "Converted", "Conversion", "In progress"]);
      for (const group of segments) resultLine(body, group, group.label, result.steps.length, group, open);
      section.append(scroll);
      if (result.breakdown_total > segments.length) section.append(element("p",
        `Showing the ${segments.length} largest of ${countFormat.format(result.breakdown_total)} groups.`, "pf-note"));
      root.append(section);
    }
    container.replaceChildren(root);
  }

  function renderTile(container, result) {
    addStyles();
    const tile = element("div", null, "pf-tile");
    tile.append(stepList(result.steps, null, null, true));
    container.replaceChildren(tile);
  }

  window.behavioralInsights ??= {};
  window.behavioralInsights.funnel = {label: "Funnel", defaultDefinition, editor, read, render, renderTile, summary};
})();
