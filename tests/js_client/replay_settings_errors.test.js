const { test, expect } = require("bun:test");
const { readFile } = require("node:fs/promises");
const { join } = require("node:path");
const { chromium } = require("playwright");

test("capture settings shows HTTP errors and lets the operator retry a save", async () => {
  const template = await readFile(join(__dirname, "../../src/app_ui.html"), "utf8");
  const browser = await chromium.launch();
  try {
    const page = await browser.newPage();
    page.setDefaultTimeout(3000);
    let failLoad = true;
    await page.route("**/*", route => {
      switch (new URL(route.request().url()).pathname) {
        case "/replay":
          return route.fulfill({ contentType: "text/html", body: template });
        case "/replay/api/capture-settings":
          if (route.request().method() === "PUT") {
            return route.fulfill({ status: 409, json: { error: "Settings changed." } });
          }
          if (failLoad) {
            return route.fulfill({ status: 502, contentType: "text/html", body: "<h1>Bad Gateway</h1>" });
          }
          return route.fulfill({
            json: { revision: 1, writable: true, settings: { console_errors: false, failed_requests: false, rule: null } },
          });
      }
      return route.fulfill({ json: {} });
    });
    await page.goto("http://hogflare.test/replay");
    const panel = page.locator("#captureSettings");
    const toggle = panel.locator("summary");
    await toggle.click();
    await panel.getByText("Could not access capture settings (HTTP 502).").waitFor();
    expect(await panel.getByRole("button", { name: "Save settings" }).isDisabled()).toBe(true);
    failLoad = false;
    await toggle.click();
    await toggle.click();
    const save = panel.getByRole("button", { name: "Save settings" });
    await save.click();
    await panel.getByText("Settings changed.").waitFor();
    expect(await save.isEnabled()).toBe(true);
  } finally {
    await browser.close();
  }
});
