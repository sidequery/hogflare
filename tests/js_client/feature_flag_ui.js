const assert = require("node:assert/strict");
const { chromium } = require("playwright");

async function main() {
    const origin = process.env.HOGFLARE_HOST;
    const browser = await chromium.launch();
    try {
        const context = await browser.newContext({
            httpCredentials: {username: "reviewer", password: "fixture-password"},
        });
        const page = await context.newPage();
        await page.goto(new URL("/feature-flags", origin).href);
        await page.getByRole("button", {name: "New flag", exact: true}).click();
        await page.getByLabel("Flag key", {exact: true}).fill("checkout-preview");
        await page.getByLabel("Enabled", {exact: true}).check();
        await page.getByText("Release conditions and payloads", {exact: true}).click();
        await page.getByLabel("Definition options (JSON)", {exact: true}).fill(JSON.stringify({
            filters: {groups: [{rollout_percentage: 0}, {rollout_percentage: 100}]},
        }));
        await page.getByLabel("Distinct ID").fill("checkout-tester");
        await page.getByRole("button", {name: "Evaluate draft"}).click();
        await page.getByText("Enabled · Rule 2 · match", {exact: true}).waitFor();

        await page.getByRole("button", {name: "Publish changes"}).click();
        await page.getByText("Published revision 1.", {exact: true}).waitFor();
        await page.reload();
        await page.getByRole("button", {name: "checkout-preview", exact: true}).waitFor();
        assert.equal(await page.getByLabel("Flag key", {exact: true}).inputValue(), "checkout-preview");

        await page.getByRole("button", {name: "Revision 0 · deployment configuration"}).click();
        await page.getByRole("button", {name: "Publish this revision again"}).click();
        await page.getByText("Published revision 2.", {exact: true}).waitFor();
        await page.getByText("No flags yet.", {exact: true}).waitFor();
    } finally {
        await browser.close();
    }
}

main().catch(error => {console.error(error); process.exitCode = 1;});
