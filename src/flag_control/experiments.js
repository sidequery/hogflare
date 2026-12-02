"use strict";

const el = id => document.getElementById(id);
const endpoint = "/experiments/api/definitions";
const number = new Intl.NumberFormat();
const percent = new Intl.NumberFormat(undefined, {style: "percent", maximumFractionDigits: 1});
const allocationPercent = new Intl.NumberFormat(undefined, {style: "percent", maximumFractionDigits: 2});
const signedPercent = new Intl.NumberFormat(undefined, {
    style: "percent", maximumFractionDigits: 1, signDisplay: "exceptZero"
});
const signedPoints = new Intl.NumberFormat(undefined, {
    maximumFractionDigits: 1, signDisplay: "exceptZero"
});
let project, selectedId, editingId, saving = false, resultRequest = 0;

function node(tag, text, style) {
    const item = document.createElement(tag);
    if (text != null) item.textContent = text;
    if (style) item.className = style;
    return item;
}

function action(text, handler, style) {
    const button = node("button", text, style);
    button.type = "button";
    button.onclick = handler;
    return button;
}

function badge(item, status) {
    item.dataset.state = status === "running" ? "active" : status === "stopped" ? "ignored" : status;
    item.textContent = status[0].toUpperCase() + status.slice(1);
}

function option(text, value = text) {
    const item = node("option", text);
    item.value = value;
    return item;
}

function table(columns) {
    const result = node("table");
    const heading = result.createTHead().insertRow();
    for (const label of columns) {
        const th = node("th", label);
        th.scope = "col";
        heading.append(th);
    }
    return result;
}

function dateTime(value) {
    return new Intl.DateTimeFormat(undefined, {dateStyle: "medium", timeStyle: "short"}).format(new Date(value));
}

async function api(path = "", method = "GET", body) {
    const response = await fetch(endpoint + path, {
        method, headers: body ? {"Content-Type": "application/json"} : {},
        body: body ? JSON.stringify(body) : undefined,
    });
    if (!response.ok) {
        const text = await response.text();
        let message = text;
        try { message = JSON.parse(text).error || text; } catch {}
        const error = new Error(message || "Request failed (" + response.status + ").");
        error.status = response.status;
        throw error;
    }
    return response.json();
}

function notice(message) {
    el("notice").textContent = message;
}

function currentExperiment() {
    return project.experiments.find(experiment => experiment.id === selectedId);
}

function navigate(id) {
    const url = new URL(location.href);
    if (id) url.searchParams.set("id", id);
    else url.searchParams.delete("id");
    history.pushState(null, "", url);
    render();
    if (id) el("selected-name").focus();
    else el("new").focus();
}

function render() {
    selectedId = new URL(location.href).searchParams.get("id");
    ++resultRequest;
    el("definition").hidden = true;
    const selected = currentExperiment();
    el("new").hidden = Boolean(selected);
    el("new").disabled = !project.writable || !project.flags.length;
    el("selected").hidden = !selected;
    el("overview").hidden = Boolean(selected);
    if (selected) {
        renderDetails(selected);
        return;
    }
    const list = el("list");
    if (!project.experiments.length) {
        const message = project.flags.length
            ? "No experiments yet. Choose an existing multivariate flag to start a draft."
            : "Enable a person-level multivariate flag with a shared variant split to create an experiment.";
        list.replaceChildren(node("p", message, "empty"));
        return;
    }
    const experiments = table(["Experiment", "Flag", "Primary event", "Status"]);
    const body = experiments.createTBody();
    for (const experiment of project.experiments) {
        const row = body.insertRow();
        row.insertCell().append(action(experiment.name, () => navigate(experiment.id), "row-action"));
        row.insertCell().append(node("code", experiment.flag));
        row.insertCell().append(node("code", experiment.conversion_event));
        const state = node("span", null, "status-pill");
        badge(state, experiment.status);
        row.insertCell().append(state);
    }
    list.replaceChildren(experiments);
}

function allocation(flag, draft) {
    const control = el("control"), fields = el("allocation");
    const variants = flag?.variants ?? [];
    control.replaceChildren(...variants.map(arm => option(arm.variant)));
    if (draft) control.value = draft.control;
    const currentShares = variants.map(arm => Math.round(arm.percentage * 100));
    const currentSum = currentShares.reduce((total, share) => total + share, 0);
    const useCurrent = currentSum === 10_000 && currentShares.every(share => share > 0);
    const equal = Math.floor(10_000 / variants.length);
    fields.replaceChildren(...variants.map((arm, index) => {
        const points = draft?.allocation.find(allocation => allocation.variant === arm.variant)?.basis_points
            ?? (useCurrent ? currentShares[index] : equal + (index < 10_000 % variants.length ? 1 : 0));
        const label = node("label", arm.variant, "field");
        const input = node("input");
        input.type = "number";
        input.required = true;
        input.min = "0.01";
        input.max = "100";
        input.step = "0.01";
        input.value = points / 100;
        input.dataset.variant = arm.variant;
        label.append(input);
        return label;
    }));
}

function edit(draft) {
    editingId = draft?.id ?? null;
    el("overview").hidden = true;
    el("selected").hidden = true;
    el("new").hidden = true;
    el("definition").hidden = false;
    el("form-title").textContent = draft ? "Edit draft" : "New experiment";
    el("flag").replaceChildren(...project.flags.map(flag => option(flag.key)));
    if (draft && project.flags.some(flag => flag.key === draft.flag)) el("flag").value = draft.flag;
    const selectedFlag = project.flags.find(flag => flag.key === el("flag").value);
    allocation(selectedFlag, selectedFlag.key === draft?.flag ? draft : null);
    el("name").value = draft?.name ?? "";
    el("conversion").value = draft?.conversion_event ?? "";
    el("guardrail").value = draft?.guardrail_event ?? "$exception";
    el("window").value = draft?.window_hours ?? 24;
    el("name").focus();
}

function renderDetails(experiment) {
    el("selected-name").textContent = experiment.name;
    badge(el("selected-status"), experiment.status);
    const flagLink = node("a", experiment.flag, "row-action");
    flagLink.href = "/feature-flags?" + new URLSearchParams({flag: experiment.flag});
    const settings = [
        ["Feature flag", flagLink],
        ["Primary event", experiment.conversion_event],
        ["Guardrail event", experiment.guardrail_event],
        ["Outcome window", experiment.window_hours + " h"],
    ];
    if (experiment.started_at) settings.push(["Enrollment started", dateTime(experiment.started_at)]);
    if (experiment.stopped_at) settings.push(["Enrollment stopped", dateTime(experiment.stopped_at)]);
    if (experiment.followup_ends_at) {
        settings.push(["Follow-up ends", dateTime(experiment.followup_ends_at)]);
    }
    if (experiment.shipped_at) settings.push(["Published variant", experiment.shipped_variant]);
    if (!experiment.started_at) {
        settings.push(["Allocation", experiment.allocation.map(arm =>
            arm.variant + " (" + allocationPercent.format(arm.basis_points / 10_000) + ")").join(", ")]);
        settings.push(["Control", experiment.control]);
    }
    el("settings").replaceChildren(...settings.map(([label, value]) => {
        const item = node("div"), detail = node("dd");
        detail.append(value);
        item.append(node("dt", label), detail);
        return item;
    }));
    const controls = el("state-actions");
    controls.replaceChildren();
    if (project.writable) {
        if (experiment.status === "draft") {
            if (project.flags.length) controls.append(action("Edit draft", () => edit(experiment)));
            const start = action("Start enrollment", () => transition(experiment, {action: "start"}), "primary");
            start.disabled = !project.flags.some(flag => flag.key === experiment.flag);
            controls.append(start, node("small", "Starting publishes this allocation to the selected flag."));
        } else if (experiment.status === "running") {
            controls.append(action("Stop enrollment", () => transition(experiment, {action: "stop"})));
        } else if (experiment.status === "stopped") {
            const mature = Date.now() >= Date.parse(experiment.followup_ends_at);
            const choice = node("select");
            choice.setAttribute("aria-label", "Variant to publish");
            choice.append(option("Choose a variant", ""), ...experiment.allocation.map(arm => option(arm.variant)));
            choice.disabled = !mature;
            const ship = action("Publish variant", () => transition(experiment, {action: "ship", variant: choice.value}), "primary");
            ship.disabled = true;
            choice.onchange = () => { ship.disabled = !choice.value; };
            const context = mature
                ? "Publishes the selected variant for 100% of eligible traffic."
                : "Enrollment is closed. The flag keeps its allocation while outcomes mature.";
            controls.append(choice, ship, node("small", context));
        }
    }
    el("results").hidden = !experiment.started_at;
    if (experiment.started_at) loadResults(experiment);
}

const qualityMessages = {
    followup_incomplete: "Follow-up is still open. Only people with a completed outcome window are included in the outcome rates.",
    insufficient_outcomes: "At least one arm has fewer than 30 people with a completed window.",
    sample_ratio_mismatch: "The observed allocation differs from the planned split. Investigate before interpreting lift.",
    sample_ratio_insufficient: "Too few exposures to test the sample ratio.",
    mixed_exposure: "Some people received multiple variants. They are counted in their first assigned arm.",
    unversioned_exposure: "Some first exposures came from SDKs that did not report a flag version.",
    invalid_exposure: "Some calls used an unknown variant or could not be linked to a person.",
};

function outcome(cell, hits, denominator, rate) {
    if (!denominator) {
        cell.textContent = "—";
        return;
    }
    cell.textContent = percent.format(rate);
    cell.append(node("small", number.format(hits) + " / " + number.format(denominator), "arm-detail"));
}

function difference(cell, data) {
    if (!data) {
        cell.textContent = "—";
        return;
    }
    cell.textContent = signedPoints.format(100 * data.absolute_lift) + " pp";
    if (data.relative_lift != null) {
        cell.append(node("small", signedPercent.format(data.relative_lift) + " relative", "arm-detail"));
    }
    if (data.interval) {
        const limits = data.interval.map(bound => signedPoints.format(bound * 100));
        cell.append(node("small", "95% family-wise: " + limits.join(" to ") + " pp", "arm-detail"));
    }
}

async function loadResults(experiment) {
    const request = ++resultRequest;
    el("refresh").disabled = true;
    el("method").hidden = true;
    el("results-status").textContent = "Loading warehouse results…";
    el("quality-list").replaceChildren();
    el("results-table").replaceChildren();
    try {
        const data = await api("/" + experiment.id + "/results");
        if (request !== resultRequest) return;
        const quality = data.interpretation.map(key => qualityMessages[key]);
        if (data.excluded_stale_calls) {
            quality.push(number.format(data.excluded_stale_calls) + " stale, overridden or bootstrapped calls were excluded from enrollment.");
        }
        el("quality-list").replaceChildren(...quality.map(message => node("li", message)));
        const ratio = data.sample_ratio.p_value;
        const ratioText = ratio == null ? "" : " · Sample ratio p " + (ratio < 0.001 ? "< 0.001" : "= " + ratio.toFixed(3));
        const sample = data.arms.reduce((total, arm) => total + arm.exposed, 0);
        el("results-status").textContent = (sample ? "Outcomes through " + dateTime(data.as_of) : "No eligible exposures observed.") + ratioText;
        const frame = table(["Variant", "Planned split", "Exposed", "Mature", "Conversion", "Conversion lift", "Guardrail", "Guardrail change"]);
        const body = frame.createTBody();
        for (const arm of data.arms) {
            const row = body.insertRow();
            const name = row.insertCell();
            name.append(node("code", arm.variant));
            if (arm.variant === experiment.control) name.append(node("small", "Control", "arm-detail"));
            row.insertCell().textContent = allocationPercent.format(arm.basis_points / 10_000);
            const exposed = row.insertCell();
            exposed.textContent = number.format(arm.exposed);
            if (arm.mixed) exposed.append(node("small", number.format(arm.mixed) + " mixed", "arm-detail"));
            row.insertCell().textContent = number.format(arm.mature);
            outcome(row.insertCell(), arm.converted, arm.mature, arm.conversion_rate);
            difference(row.insertCell(), arm.conversion_comparison);
            outcome(row.insertCell(), arm.guardrail, arm.mature, arm.guardrail_rate);
            difference(row.insertCell(), arm.guardrail_comparison);
        }
        el("results-table").replaceChildren(frame);
        el("method").hidden = false;
    } catch (error) {
        if (request === resultRequest) el("results-status").textContent = error.message;
    } finally {
        if (request === resultRequest) el("refresh").disabled = false;
    }
}

async function mutate(path, method, body) {
    if (saving) return;
    saving = true;
    el("save").disabled = true;
    for (const control of el("state-actions").querySelectorAll("button, select")) control.disabled = true;
    notice("");
    try {
        const result = await api(path, method, {expected_revision: project.revision, ...body});
        project = await api();
        if (selectedId === result.experiment.id) render();
        else navigate(result.experiment.id);
    } catch (error) {
        notice(error.message);
        if (error.status === 409) {
            try { project = await api(); } catch {}
        }
        if (el("definition").hidden && currentExperiment()) renderDetails(currentExperiment());
    } finally {
        el("save").disabled = false;
        saving = false;
    }
}

function transition(experiment, action) {
    return mutate("/" + experiment.id, "POST", action);
}

el("new").onclick = () => edit(null);
el("cancel").onclick = () => render();
el("navigation-back").onclick = () => navigate(null);
el("refresh").onclick = () => renderDetails(currentExperiment());
el("flag").onchange = () => allocation(project.flags.find(flag => flag.key === el("flag").value));
el("form").onsubmit = event => {
    event.preventDefault();
    const arms = [...el("allocation").querySelectorAll("input")].map(input => ({
        variant: input.dataset.variant, basis_points: Math.round(input.valueAsNumber * 100),
    }));
    if (arms.reduce((total, arm) => total + arm.basis_points, 0) !== 10_000) {
        notice("Variant allocations must total 100%.");
        return;
    }
    const definition = {
        name: el("name").value, flag: el("flag").value, control: el("control").value,
        conversion_event: el("conversion").value, guardrail_event: el("guardrail").value,
        window_hours: el("window").valueAsNumber, allocation: arms,
    };
    mutate(editingId ? "/" + editingId : "", editingId ? "PUT" : "POST", {definition});
};
window.addEventListener("popstate", () => { if (project) render(); });

api().then(value => {
    project = value;
    if (!project.writable && document.documentElement.dataset.adminRole !== "viewer") notice("This deployment needs a persistent flag store to manage experiments.");
    render();
}).catch(error => {
    el("list").replaceChildren(node("p", error.message, "empty"));
});
