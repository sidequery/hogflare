const assert = require("node:assert/strict");
const { chromium } = require("playwright");

const definitions = "/experiments/api/definitions";
const config = "/feature-flags/api/config";

async function run() {
    const browser = await chromium.launch({executablePath: process.env.HOGFLARE_TEST_CHROMIUM});
    try {
        const app = process.env.HOGFLARE_HOST;
        const context = await browser.newContext({
            baseURL: app,
            httpCredentials: {username: "reviewer", password: "fixture-password"},
        });
        const page = await context.newPage();
        async function get(path) {
            const response = await page.request.get(path);
            assert.equal(response.status(), 200, await response.text());
            return response.json();
        }
        async function decide(country) {
            const response = await page.request.post("/flags?v=2", {data: {
                token: "a", distinct_id: "qualifier", person_properties: {country},
            }});
            assert.equal(response.status(), 200, await response.text());
            return response.json();
        }
        await page.goto(process.env.HOGFLARE_EXPERIMENT_ID
            ? "/experiments?id=" + process.env.HOGFLARE_EXPERIMENT_ID : "/experiments");
        assert.equal(await page.getByRole("link", {name: "Experiments", exact: true}).getAttribute("aria-current"), "page");
        if (process.env.HOGFLARE_EXPERIMENT_ID) {
            await page.getByRole("heading", {name: "Checkout split"}).waitFor();
            const id = process.env.HOGFLARE_EXPERIMENT_ID;
            const measured = await get(definitions + "/" + id + "/results");
            assert.deepEqual(measured.interpretation, [], JSON.stringify(measured));
            assert.equal(measured.arms[1].converted, 24, JSON.stringify(measured));
            await page.getByText("95% family-wise:", {exact: false}).first().waitFor();
            const treatment = page.getByRole("row").filter({hasText: "treatment"});
            assert.match(await treatment.innerText(), /60%/);
            assert.match(await treatment.innerText(), /\+35 pp/);
            for (const width of [320, 401, 431]) {
                await page.setViewportSize({width, height: 800});
                assert.equal(await page.evaluate(() => document.documentElement.scrollWidth), width);
            }
            const before = (await get(config)).current;
            const stale = await page.request.post(definitions + "/" + id, {data: {
                action: "ship", variant: "treatment", expected_revision: before.revision - 1,
            }});
            assert.equal(stale.status(), 409, await stale.text());
            await page.getByRole("combobox", {name: "Variant to publish"}).selectOption("treatment");
            await page.getByRole("button", {name: "Publish variant"}).click();
            await page.getByText("Shipped", {exact: true}).waitFor();
            const after = (await get(config)).current;
            assert.equal(after.revision, before.revision + 1);
            const expected = structuredClone(before.configuration);
            expected.flags[0].version++;
            expected.flags[0].filters.multivariate.variants[0].rollout_percentage = 0;
            expected.flags[0].filters.multivariate.variants[1].rollout_percentage = 100;
            assert.deepEqual(after.configuration, expected);
            assert.equal((await decide("US")).featureFlags.checkout, "treatment");
            assert.equal((await decide("CA")).featureFlags.checkout, false);
            assert.equal((await get(definitions + "/" + id + "/results")).arms[1].converted, 24);
            await page.reload();
            await page.getByText("Shipped", {exact: true}).waitFor();
            return;
        }

        await page.getByRole("button", {name: "New experiment"}).click();
        await page.getByLabel("Name", {exact: true}).fill("Checkout draft");
        await page.getByLabel("Outcome window (hours)").fill("1");
        await page.getByLabel("Primary conversion event").fill("bought");
        await page.getByLabel("control", {exact: true}).fill("50");
        await page.getByLabel("treatment", {exact: true}).fill("50");
        await page.getByRole("button", {name: "Save draft"}).click();
        await page.getByRole("heading", {name: "Checkout draft"}).waitFor();
        await page.getByRole("button", {name: "Edit draft"}).click();
        await page.getByLabel("Name", {exact: true}).fill("Checkout split");
        await page.getByRole("button", {name: "Save draft"}).click();
        await page.getByRole("heading", {name: "Checkout split"}).waitFor();
        const id = new URL(page.url()).searchParams.get("id");
        const base = (await get(config)).current;
        await page.getByRole("button", {name: "Start enrollment"}).click();
        await page.getByText("Running", {exact: true}).waitFor();
        await page.getByText("No eligible exposures observed.", {exact: true}).waitFor();
        const active = (await get(config)).current;
        assert.equal(active.revision, base.revision + 1);
        const expected = structuredClone(base.configuration);
        expected.flags[0].version++;
        for (const arm of expected.flags[0].filters.multivariate.variants) arm.rollout_percentage = 50;
        assert.deepEqual(active.configuration, expected);
        const flags = await decide("US");
        assert.ok(["control", "treatment"].includes(flags.featureFlags.checkout));
        assert.equal(flags.flags.checkout.metadata.version, expected.flags[0].version);
        assert.equal((await decide("CA")).featureFlags.checkout, false);
        const sdkPage = await context.newPage();
        await sdkPage.route(new URL("/experiment-fixture", app).href, route =>
            route.fulfill({contentType: "text/html", body: "<!doctype html><title>Experiment SDK fixture</title>"}));
        await sdkPage.goto("/experiment-fixture");
        await sdkPage.addScriptTag({path: require.resolve("posthog-js/dist/array.js")});
        await sdkPage.evaluate(host => {
            posthog.init("a", {
                api_host: host,
                capture_pageview: false,
                capture_pageleave: false,
                autocapture: false,
                disable_session_recording: true,
                before_send: () => null,
            });
            const capture = posthog.capture.bind(posthog);
            posthog.capture = (event, properties, options) => {
                if (event === "$feature_flag_called") window.observedExposure = properties;
                return capture(event, properties, options);
            };
            posthog.setPersonPropertiesForFlags({country: "US"});
        }, app);
        await sdkPage.waitForFunction(() => typeof posthog.getFeatureFlag("checkout", {send_event: false}) === "string");
        const exposure = await sdkPage.evaluate(() => {
            const variant = posthog.getFeatureFlag("checkout", {send_event: true});
            return {variant, event: window.observedExposure};
        });
        assert.equal(exposure.event.$feature_flag, "checkout");
        assert.equal(exposure.event.$feature_flag_response, exposure.variant);
        assert.equal(exposure.event.$feature_flag_version, expected.flags[0].version);
        await sdkPage.close();
        const invalid = structuredClone(active.configuration);
        invalid.flags[0].active = false;
        const locked = await page.request.put(config, {data: {
            configuration: invalid, expected_revision: active.revision,
        }});
        assert.equal(locked.status(), 400, await locked.text());
        assert.match(await locked.text(), /held by experiment/);
        const crossProject = await page.request.get(definitions + "/" + id + "/results?api_key=foreign");
        assert.equal(crossProject.status(), 403, await crossProject.text());
        await page.getByRole("button", {name: "Stop enrollment"}).click();
        await page.getByText("Stopped", {exact: true}).waitFor();
        assert.equal(await page.getByRole("button", {name: "Publish variant"}).isDisabled(), true);
        const stopped = await get(definitions);
        const early = await page.request.post(definitions + "/" + id, {data: {
            action: "ship", variant: "treatment", expected_revision: stopped.revision,
        }});
        assert.equal(early.status(), 400, await early.text());
        const otherFlagChange = structuredClone(active.configuration);
        otherFlagChange.flags[1].description = "Independently released";
        const independent = await page.request.put(config, {data: {
            configuration: otherFlagChange, expected_revision: stopped.revision,
        }});
        assert.equal(independent.status(), 200, await independent.text());
        assert.deepEqual((await get(definitions)).experiments, stopped.experiments);
        const markerRange = new URLSearchParams({
            date_from: new Date(Date.now() - 60_000).toISOString(),
            date_to: new Date(Date.now() + 60_000).toISOString(),
        });
        const releases = await get("/analytics/api/releases?" + markerRange);
        assert.deepEqual(releases.markers.map(marker => marker.revision), [stopped.revision + 1, active.revision]);
        assert.deepEqual(releases.markers.map(marker => marker.flags), [["independent"], ["checkout"]]);
    } finally {
        await browser.close();
    }
}

run().catch(error => { console.error(error); process.exitCode = 1; });
