let releaseMarkers = { markers: [] };

async function readReleaseMarkers(body, params, signal) {
  const series = body.series || [];
  const start = params.get("date_from") || (series.length && insightBucketDate(series[0].bucket).toISOString());
  const end = params.get("date_to") || (series.length && insightBucketEnd(insightBucketDate(series.at(-1).bucket), body.focus.granularity).toISOString());
  if (!start || !end) return { markers: [] };
  try {
    return await requestJson("/analytics/api/releases", new URLSearchParams({date_from:start, date_to:end}), {signal});
  } catch (error) {
    return {markers: [], error: "Release markers unavailable. " + error.message};
  }
}

function showDeploymentForm() {
  const {dialog, body, status, signal} = insightDialog("Mark deployment");
  const form = document.createElement("form");
  const label = insightTextField(form, "Release name", "label", "");
  label.required = true;
  label.maxLength = 200;
  const time = insightTextField(form, "Deployment time (local)", "time", "");
  time.type = "datetime-local";
  time.required = true;
  const now = new Date();
  time.value = new Date(+now - now.getTimezoneOffset() * 60000).toISOString().slice(0, 16);
  const save = insightSubmit(form, "Save deployment");
  body.append(form);
  form.addEventListener("submit", async event => {
    event.preventDefault();
    save.disabled = true;
    try {
      const marker = await requestJson("/analytics/api/releases", null, {
        method:"POST", headers:{"Content-Type":"application/json"}, signal,
        body:JSON.stringify({label:label.value.trim(), at:new Date(time.value).toISOString()}),
      });
      dialog.close();
      if (insightRelativePreset) refreshDatePresetRange(insightRelativePreset);
      requestAnalyticsSearch();
      showReleaseImpact(marker);
    } catch (error) {
      if (!signal.aborted) status.textContent = error.message;
      save.disabled = false;
    }
  });
}

function releaseLabel(marker) {
  const keys = marker.flags?.length ? " · " + marker.flags.join(", ") : "";
  return marker.label + keys;
}

function appendReleaseLegend(panel) {
  if (releaseMarkers.error) {
    const note = document.createElement("p");
    note.className = "chart-note";
    note.textContent = releaseMarkers.error;
    panel.append(note);
  } else if (releaseMarkers.markers.length) {
    const details = document.createElement("details");
    const summary = document.createElement("summary");
    summary.textContent = releaseMarkers.truncated ? "Latest 100 release markers in range" : "Release markers (" + releaseMarkers.markers.length + ")";
    details.append(summary);
    for (const marker of releaseMarkers.markers) {
      details.append(insightButton(releaseLabel(marker) + " · " + marker.at, () => showReleaseImpact(marker)));
    }
    panel.append(details);
  }
}

function appendReleaseLines(svg, series, focus, chart, xAt) {
  const starts = series.map(point => +insightBucketDate(point.bucket));
  const end = +insightBucketEnd(new Date(starts.at(-1)), focus.granularity);
  for (const marker of releaseMarkers.markers) {
    const time = Date.parse(marker.at);
    if (time < starts[0] || time >= end) continue;
    const bucket = starts.findLastIndex(start => start <= time);
    // The chart plots its values at bucket starts. Mark the containing bucket.
    const x = xAt(bucket);
    const group = document.createElementNS(svg.namespaceURI, "g");
    group.setAttribute("role", "button");
    group.setAttribute("tabindex", "0");
    group.setAttribute("aria-label", "Inspect release " + releaseLabel(marker));
    group.style.cursor = "pointer";
    const title = document.createElementNS(svg.namespaceURI, "title");
    title.textContent = releaseLabel(marker) + " · " + marker.at;
    const line = document.createElementNS(svg.namespaceURI, "line");
    for (const [key, value] of Object.entries({x1:x, x2:x, y1:chart.top, y2:chart.top + chart.height, stroke:"var(--muted)", "stroke-dasharray":"3 4"})) line.setAttribute(key, value);
    const pin = document.createElementNS(svg.namespaceURI, "circle");
    for (const [key, value] of Object.entries({cx:x, cy:chart.top + 4, r:5, fill:"var(--series)"})) pin.setAttribute(key, value);
    line.setAttribute("pointer-events", "none");
    svg.append(line);
    const hit = document.createElementNS(svg.namespaceURI, "circle");
    for (const [key, value] of Object.entries({cx:x, cy:chart.top + 4, r:11, fill:"transparent"})) hit.setAttribute(key, value);
    group.append(title, hit, pin);
    group.addEventListener("click", () => showReleaseImpact(marker));
    group.addEventListener("keydown", event => {
      if (event.key === "Enter" || event.key === " ") {
        event.preventDefault();
        showReleaseImpact(marker);
      }
    });
    svg.append(group);
  }
}

function showReleaseImpact(marker) {
  const {body, status, signal} = insightDialog(releaseLabel(marker));
  const form = document.createElement("form");
  const conversion = insightTextField(form, "Conversion event", "conversion", insightField("event_name"));
  const flag = insightTextField(form, "Exposure flag key", "flag", marker.flags?.[0] || "");
  const hours = insightTextField(form, "Hours on each side", "hours", "24");
  hours.type = "number"; hours.min = "1"; hours.max = "168"; hours.required = true;
  insightSubmit(form, "Compare");
  const result = document.createElement("section");
  body.append(form, result);
  let sequence = 0;
  async function update() {
    const seq = ++sequence;
    status.textContent = "Comparing sessions…";
    result.replaceChildren();
    try {
      const params = new URLSearchParams({conversion_event:conversion.value.trim(), flag:flag.value.trim(), hours:hours.value});
      const data = await requestJson("/analytics/api/releases/" + encodeURIComponent(marker.id) + "/impact", params, {signal});
      if (signal.aborted || seq !== sequence) return;
      const add = (tag, text) => {
        const el = document.createElement(tag);
        el.textContent = text;
        result.append(el);
        return el;
      };
      const clock = value => new Date(value).toLocaleString(undefined, {timeZone:"UTC", dateStyle:"medium", timeStyle:"medium"});
      add("p", "Project sessions · UTC" + (data.partial ? " · Partial windows matched to elapsed time" : ""));
      for (const period of ["before", "after"]) {
        const [start, end] = period === "before" ? [data.start, data.at] : [data.at, data.end];
        add("h3", (period === "before" ? "Before" : "After") + " · " + clock(start) + " – " + clock(end));
        add("p", releaseRate(data.periods[period]));
      }
      if (!data.conversion_event) add("p", "Enter a conversion event to compare rates.");
      if (data.flag) {
        add("h3", "Observed flag exposures · " + data.flag);
        if (!data.exposures.length) add("p", "No matching SDK flag calls in these windows.");
        for (const row of data.exposures) {
          const unit = row.exposed_people === 1 ? "exposed person" : "exposed people";
          add("p", [row.period, row.variant, row.exposed_people + " " + unit, releaseRate(row)].join(" · "));
        }
      }
      add("h3", "New issues (" + data.new_issue_count + ")");
      for (const issue of data.issues) {
        const row = add("p", "");
        const link = document.createElement("a");
        link.textContent = issue.label || issue.fingerprint;
        link.href = "/errors?" + new URLSearchParams({issue:issue.fingerprint});
        row.append(link);
      }
      add("h3", "Sessions after release (" + data.periods.after.eligible + ")");
      for (const session of data.sessions) {
        const row = add("p", "");
        const link = document.createElement("a");
        link.textContent = session.id;
        link.href = "/replay?" + new URLSearchParams({session_id:session.id, event_at:session.at});
        row.append(link);
      }
      if (data.new_issue_count > data.issues.length || data.periods.after.eligible > data.sessions.length) add("p", "Showing up to 20 issues and sessions.");
      status.textContent = "";
    } catch (error) {
      if (!signal.aborted && seq === sequence) status.textContent = error.message;
    }
  }
  form.addEventListener("submit", event => { event.preventDefault(); update(); });
  update();
}

function releaseRate(row) {
  if (row.converted == null) return row.eligible + " eligible sessions";
  const percent = row.eligible ? " (" + new Intl.NumberFormat(undefined, {style:"percent", maximumFractionDigits:1}).format(row.converted / row.eligible) + ")" : "";
  return row.converted + " converted / " + row.eligible + " eligible sessions" + percent;
}
