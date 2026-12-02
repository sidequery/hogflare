// Configurable retention on the saved-insights surface.
(() => {
  const defaultDefinition = {start_event: "$pageview", return_event: "$pageview", period: "day", horizon: 7};
  const number = new Intl.NumberFormat();
  const percentage = new Intl.NumberFormat(undefined, {style: "percent", maximumFractionDigits: 1});
  const maxHorizon = 30;
  const svgNamespace = "http://www.w3.org/2000/svg";
  let fieldSequence = 0;

  function element(tag, text, className) {
    const node = document.createElement(tag);
    if (text !== undefined) node.textContent = text;
    if (className) node.className = className;
    return node;
  }

  function button(text, click, className = "button secondary") {
    const control = element("button", text, className);
    control.type = "button";
    control.addEventListener("click", click);
    return control;
  }

  function field(container, caption, input) {
    const label = element("label", caption, "retention-field");
    label.append(input);
    container.append(label);
  }

  function input(name, value, type = "text") {
    const control = element("input");
    control.name = name;
    control.type = type;
    control.value = value;
    if (type === "text") control.maxLength = 256;
    return control;
  }

  function suggestEvents(container, control) {
    if (typeof fetchEventCatalog !== "function") return;
    const options = element("datalist");
    options.id = "retention-events-" + ++fieldSequence;
    control.setAttribute("list", options.id);
    control.autocomplete = "off";
    container.append(options);
    let timer, request;
    const schedule = () => {
      clearTimeout(timer);
      request?.abort();
      timer = setTimeout(async () => {
        if (!control.isConnected) return;
        const current = new AbortController();
        request = current;
        try {
          const events = await fetchEventCatalog(control.value.trim(), current.signal);
          if (!current.signal.aborted && control.isConnected) {
            options.replaceChildren(...events.map(event => new Option(event.name, event.name)));
          }
        } catch {
          // Event entry works without warehouse suggestions.
        }
      }, 160);
    };
    control.addEventListener("focus", schedule);
    control.addEventListener("input", schedule);
  }

  function editor(container, definition) {
    definition = {...defaultDefinition, ...definition};
    container.replaceChildren();
    for (const [name, caption] of [["start_event", "Start event"], ["return_event", "Return event"]]) {
      const event = input(name, definition[name]);
      event.required = true;
      field(container, caption, event);
      suggestEvents(container, event);
    }
    const period = element("select");
    period.name = "period";
    period.add(new Option("Daily (UTC)", "day"));
    period.add(new Option("Weekly (Monday UTC)", "week"));
    period.value = definition.period;
    field(container, "Cohort interval", period);
    const horizon = input("horizon", definition.horizon, "number");
    horizon.min = 1;
    horizon.max = maxHorizon;
    horizon.required = true;
    field(container, "Periods after start", horizon);
    const segment = input("segment_property", definition.segment_property || "");
    segment.placeholder = "Optional";
    field(container, "Segment by start-event property", segment);
    const cohort = element("select");
    cohort.name = "cohort_id";
    cohort.add(new Option("All people", ""));
    if (definition.cohort_id) cohort.add(new Option("Saved cohort", definition.cohort_id, true, true));
    field(container, "Saved cohort", cohort);
    if (typeof loadCohortOptions === "function") {
      const options = element("select");
      options.add(new Option("All people", ""));
      loadCohortOptions(options, definition.cohort_id).then(() => {
        const selected = cohort.value;
        cohort.replaceChildren(...Array.from(options.options));
        cohort.value = selected;
      }).catch(error => {
        const feedback = element("small", error.message);
        cohort.after(feedback);
      });
    }
  }

  function read(container) {
    const value = name => container.querySelector("[name='" + name + "']").value.trim();
    const start_event = value("start_event");
    const return_event = value("return_event");
    if (!start_event || !return_event) throw new Error("Enter a start event and a return event.");
    const period = value("period");
    const horizon = Number(value("horizon"));
    if (!Number.isInteger(horizon) || horizon < 1 || horizon > maxHorizon) {
      throw new Error("Enter a horizon from 1 to " + maxHorizon + " periods.");
    }
    const segment_property = value("segment_property");
    const cohort_id = value("cohort_id");
    return {start_event, return_event, period, horizon, ...(segment_property && {segment_property}),
      ...(cohort_id && {cohort_id})};
  }

  function periodLabel(result, period, abbreviated = false) {
    if (result.definition.period === "week") return (abbreviated ? "W" : "Week ") + period;
    return (abbreviated ? "D" : "Day ") + period;
  }

  function countLabel(point) {
    return number.format(point.retained) + " of " + number.format(point.eligible);
  }

  function pointLabel(point) {
    return point.eligible ? percentage.format(point.rate) + " (" + countLabel(point) + " people returned)" : "No eligible people";
  }

  function summary(result) {
    const group = result.groups[0];
    if (!group.cohort_size) return "No people started in this range";
    const latest = group.curve.findLast(point => point.eligible > 0);
    if (!latest) return "No complete return periods";
    return periodLabel(result, latest.period) + " · " + pointLabel(latest);
  }

  function svgElement(tag, attributes, text) {
    const node = document.createElementNS(svgNamespace, tag);
    for (const [name, value] of Object.entries(attributes)) node.setAttribute(name, value);
    if (text !== undefined) node.textContent = text;
    return node;
  }

  function curveChart(result, group, compact) {
    const right = 612;
    const left = compact ? 12 : 48;
    const top = 12;
    const baseline = compact ? 55 : 94;
    const height = compact ? 68 : 124;
    const x = period => left + period / result.definition.horizon * (right - left);
    const y = rate => baseline - rate * (baseline - top);
    const chart = svgElement("svg", {
      class: "retention-curve",
      viewBox: "0 0 624 " + height,
      preserveAspectRatio: compact ? "none" : "xMidYMid meet",
      role: "img",
      "aria-label": "Weighted retention curve for " + group.label,
    });
    chart.append(svgElement("desc", {}, group.curve.map(
      point => periodLabel(result, point.period) + " " + pointLabel(point)
    ).join(". ")));
    for (const rate of [1, 0.5, 0]) {
      chart.append(svgElement("line", {
        x1: left, x2: right, y1: y(rate), y2: y(rate), class: "retention-gridline",
      }));
      if (!compact) chart.append(svgElement("text", {
        x: left - 9, y: y(rate) + 4, "text-anchor": "end",
      }, percentage.format(rate)));
    }
    const horizon = result.definition.horizon;
    const labelPeriods = new Set([0, ...(horizon > 1 ? [Math.ceil(horizon / 2)] : []), horizon]);
    if (!compact) for (const p of labelPeriods) {
      chart.append(svgElement("text", {
        x: x(p), y: baseline + 20, "text-anchor": p === horizon ? "end" : "middle",
      }, periodLabel(result, p, true)));
    }
    // An absent eligible population is a gap in the curve.
    const path = group.curve.map((point, index, points) => point.rate === null ? "" :
      (index && points[index - 1].rate !== null ? "L" : "M") + x(point.period) + "," + y(point.rate)
    ).join(" ");
    chart.append(svgElement("path", {d: path, class: "retention-curve-line"}));
    for (const point of group.curve) {
      if (point.rate === null) continue;
      const dot = svgElement("circle", {cx: x(point.period), cy: y(point.rate), r: compact ? 3.5 : 4});
      dot.append(svgElement("title", {}, periodLabel(result, point.period) + " · " + pointLabel(point)));
      chart.append(dot);
    }
    return chart;
  }

  function countsTable(result, group) {
    const details = element("details", undefined, "retention-counts");
    details.append(element("summary", "Curve counts by period"));
    const table = element("table");
    const header = table.createTHead().insertRow();
    for (const label of ["Period", "Returned", "Eligible", "Rate"]) {
      const cell = element("th", label);
      cell.scope = "col";
      header.append(cell);
    }
    const body = table.createTBody();
    for (const point of group.curve) {
      const row = body.insertRow();
      const name = element("th", periodLabel(result, point.period));
      name.scope = "row";
      row.append(name);
      for (const value of [number.format(point.retained), number.format(point.eligible),
        point.rate === null ? "—" : percentage.format(point.rate)]) {
        row.insertCell().textContent = value;
      }
    }
    details.append(table);
    return details;
  }

  function renderTile(container, result) {
    ensureStyles();
    const group = result.groups[0];
    const tile = element("div", undefined, "retention-tile");
    tile.append(element("div", summary(result), "retention-tile-value"));
    if (group.curve.some(point => point.eligible)) tile.append(curveChart(result, group, true));
    tile.append(element("small", result.definition.start_event + " → " + result.definition.return_event));
    container.replaceChildren(tile);
  }

  function render(container, result, context) {
    ensureStyles();
    const all = result.groups[0];
    const view = element("section", undefined, "retention-view");
    view.setAttribute("aria-label", "Retention analysis");
    const header = element("div", undefined, "retention-heading");
    const title = element("div");
    title.append(element("h2", "Retention"), element("p",
      result.definition.start_event + " → " + result.definition.return_event, "retention-note"));
    header.append(title);
    const segment = element("select");
    if (result.groups.length > 1) {
      for (const group of result.groups) segment.add(new Option(group.label, group.id));
      field(header, "Segment · " + result.definition.segment_property, segment);
    }
    const graph = element("div");
    const heatmap = element("div");
    view.append(header, graph, heatmap);
    container.replaceChildren(view);

    function show(group) {
      const chart = element("section", undefined, "retention-card");
      const heading = element("div", undefined, "retention-heading");
      heading.append(element("h3", "Weighted return rate"),
        element("p", number.format(group.cohort_size) + (group.cohort_size === 1 ? " person" : " people") + " started", "retention-note"));
      chart.append(heading);
      if (group.curve.some(point => point.eligible)) {
        chart.append(curveChart(result, group, false), countsTable(result, group));
      } else {
        chart.append(element("p", group.cohort_size ? "No complete return periods yet." : "No people started in this range.",
          "retention-empty"));
      }
      graph.replaceChildren(chart);
      heatmap.replaceChildren(cohortTable(result, group, context));
    }
    segment.addEventListener("change", () => show(result.groups.find(group => group.id === segment.value) || all));
    show(all);
  }

  function cohortTable(result, group, context) {
    const panel = element("section", undefined, "retention-card");
    const header = element("div", undefined, "retention-heading");
    header.append(element("h3", "Cohorts"), element("p", "UTC · Return periods must be complete", "retention-note"));
    const scroll = element("div", undefined, "retention-table-scroll");
    scroll.tabIndex = 0;
    scroll.setAttribute("role", "region");
    scroll.setAttribute("aria-label", "Scrollable cohort heatmap");
    const table = element("table", undefined, "retention-table");
    table.setAttribute("aria-label", "Cohort return rates for " + group.label);
    const top = table.createTHead().insertRow();
    for (const label of ["Cohort", "Started", ...group.curve.map(point => periodLabel(result, point.period, true))]) {
      const th = element("th", label);
      th.scope = "col";
      top.append(th);
    }
    const body = table.createTBody();
    for (const cohort of group.cohorts) {
      const row = body.insertRow();
      const day = element("th", cohort.date);
      day.scope = "row";
      row.append(day);
      row.insertCell().textContent = number.format(cohort.size);
      for (const point of cohort.cells) {
        const cell = row.insertCell();
        const prefix = cohort.date + " · " + periodLabel(result, point.period);
        if (!point.mature || !point.eligible) {
          const label = point.mature ? "No eligible people" : "Incomplete period";
          cell.append(element("span", "—", "retention-blank"));
          cell.setAttribute("aria-label", label);
          cell.title = label;
          continue;
        }
        const rate = percentage.format(point.rate);
        const value = point.retained && context?.contributors
          ? button(rate, () => showContributors(result, group, cohort, point, context), "retention-cell")
          : element("span", rate, "retention-cell");
        value.dataset.strength = String(Math.min(4, Math.ceil(point.rate * 4)));
        value.title = pointLabel(point);
        value.setAttribute("aria-label", prefix + " · " + pointLabel(point));
        value.append(element("small", countLabel(point)));
        cell.append(value);
      }
    }
    scroll.append(table);
    panel.append(header, scroll);
    return panel;
  }

  async function showContributors(result, group, cohort, point, context) {
    const {body, status, signal} = insightDialog("Returning people");
    const timeline = element("ol", undefined, "retention-contributors insight-results");
    const loadMore = button("Load more", () => load());
    loadMore.hidden = true;
    body.append(element("p", cohort.date + " · " + periodLabel(result, point.period) + " · " + group.label),
      element("p", pointLabel(point), "retention-note"), timeline, loadMore);

    async function load() {
      loadMore.disabled = true;
      status.textContent = "Loading returning people…";
      try {
        const page = await context.contributors({
          cohort_date: cohort.date,
          period_index: point.period,
          group_id: group.id,
          as_of: result.as_of,
          offset: timeline.children.length,
        }, {signal});
        if (signal.aborted) return;
        for (const item of page.contributors) timeline.append(contributorRow(item));
        loadMore.hidden = !page.has_more;
        loadMore.textContent = "Load more";
        status.textContent = timeline.children.length ? "" : "No returning people in this selection.";
      } catch (error) {
        if (signal.aborted) return;
        status.textContent = error.message;
        loadMore.hidden = false;
        loadMore.textContent = "Retry";
      } finally {
        loadMore.disabled = false;
      }
    }

    await load();
  }

  function contributorRow(item) {
    const row = element("li");
    const actor = item.return.distinct_id || item.start.distinct_id;
    if (actor) {
      const person = element("a", item.identity_id);
      person.href = "/replay?" + new URLSearchParams({mode: "person", distinct_id: actor});
      row.append(person);
    } else {
      row.append(element("strong", item.identity_id));
    }
    const events = element("div", undefined, "retention-contributor-events");
    for (const [label, occurrence] of [["Start", item.start], ["Return", item.return]]) {
      const line = element("div", undefined, "retention-contributor-event");
      const time = element("time", occurrence.created_at.slice(0, 19).replace("T", " ") + " UTC");
      time.dateTime = occurrence.created_at;
      line.append(element("span", label + " · " + occurrence.event), time);
      if (occurrence.has_replay) {
        const replay = element("a", label + " replay");
        replay.href = "/replay?" + new URLSearchParams({session_id: occurrence.session_id, event_at: occurrence.created_at});
        line.append(replay);
      }
      events.append(line);
    }
    row.append(events);
    return row;
  }

  function ensureStyles() {
    if (document.getElementById("retention-styles")) return;
    const style = element("style");
    style.id = "retention-styles";
    style.textContent = `
      .retention-view { display: grid; grid-template-columns: minmax(0, 1fr); gap: 14px; min-width: 0; width: 100%; }
      .retention-heading { display: flex; align-items: center; justify-content: space-between; flex-wrap: wrap; gap: 8px 20px; }
      .retention-heading :is(h2, h3, p) { margin: 0; overflow-wrap: anywhere; }
      .retention-heading h2 { font-size: 19px; }
      .retention-heading h3 { font-size: 14px; }
      .retention-note { color: var(--muted, #666465); font-size: 12px; }
      .retention-field { display: grid; gap: 4px; min-width: 0; font-size: 12px; overflow-wrap: anywhere; }
      .retention-field :is(input, select) { min-width: 0; max-width: 100%; }
      .retention-heading select { padding: 5px 8px; border: 1px solid var(--line, #dedce5);
        border-radius: 5px; color: inherit; background: var(--surface, #fff); }
      .retention-card { padding: 13px; border: 1px solid var(--line, #dedce5); border-radius: 7px; min-width: 0; }
      .retention-curve { width: 100%; display: block; overflow: visible; }
      .retention-curve text { font-size: 12px; fill: var(--muted, #666465); }
      .retention-gridline { stroke: var(--line, #dedce5); stroke-width: 1; }
      .retention-curve-line { stroke: var(--accent, #6254d8); stroke-width: 2; fill: none; stroke-linejoin: round; }
      .retention-curve circle { fill: var(--accent, #6254d8); }
      .retention-tile { width: 100%; min-width: 0; display: grid; gap: 5px; }
      .retention-tile-value { font-weight: 650; }
      .retention-empty { margin: 12px 0 0; color: var(--muted, #666465); }
      .retention-table-scroll { overflow: auto; max-height: min(530px, 65vh); margin-top: 10px; }
      .retention-table-scroll:focus-visible, .retention-cell:focus-visible { outline: 2px solid var(--accent, #6254d8); outline-offset: -2px; }
      .retention-table { width: 100%; border-spacing: 3px; font-size: 12px; }
      .retention-table td, .retention-table th { text-align: center; }
      .retention-table th { padding: 4px 6px; background: var(--surface, #fff); white-space: nowrap; }
      .retention-table thead th { position: sticky; top: 0; z-index: 2; }
      .retention-table tr > :first-child { position: sticky; left: 0; text-align: left; z-index: 1; }
      .retention-table thead tr > :first-child { z-index: 3; }
      .retention-cell, .retention-blank { min-width: 66px; min-height: 39px; display: grid; place-content: center;
        width: 100%; border-radius: 4px; padding: 3px 4px; color: #312354; border: 1px solid transparent;
        font-size: 12px; font-weight: 650; background: #f2eff9; white-space: nowrap; }
      .retention-cell small { font-size: 10px; font-weight: 450; color: inherit; }
      .retention-cell[data-strength="0"] { color: #514c5e; background: #f4f3f6; }
      .retention-cell[data-strength="2"] { background: #e5dcfa; }
      .retention-cell[data-strength="3"] { background: #d4c7f4; }
      .retention-cell[data-strength="4"] { background: #bfaeea; }
      button.retention-cell:hover { border-color: var(--accent, #6254d8); }
      .retention-blank { font-weight: 400; background: #faf9fa; color: #726f76; }
      .retention-counts { font-size: 12px; color: var(--muted, #666465); }
      .retention-counts summary { cursor: pointer; width: fit-content; }
      .retention-counts table { margin-top: 7px; border-spacing: 0; }
      .retention-counts :is(th, td) { padding: 3px 9px; text-align: right; }
      .retention-contributors { padding: 0; margin: 10px 0; list-style: none; }
      .retention-contributors li { border-top: 1px solid var(--line, #dedce5); padding-top: 8px; overflow-wrap: anywhere; }
      .retention-contributor-events { display: grid; gap: 4px; margin-top: 5px; }
      .retention-contributor-event { display: flex; flex-wrap: wrap; gap: 2px 12px; font-size: 12px; }
      .retention-contributor-event time { color: var(--muted, #666465); }
    `;
    document.head.append(style);
  }

  window.behavioralInsights ??= {};
  window.behavioralInsights.retention = {label: "Retention", defaultDefinition, editor, read, render, renderTile, summary};
})();
