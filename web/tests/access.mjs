import { chromium, firefox, webkit } from "playwright";
import { serve } from "./server.mjs";
import assert from "node:assert/strict";
const server = await serve();
const failures = [];
try {
  for (const engine of [chromium, firefox, webkit]) {
    const b = await engine.launch(
      engine === chromium
        ? { executablePath: process.env.CHROME || "/usr/bin/chromium" }
        : {},
    );
    try {
      const p = await b.newPage({ viewport: { width: 1280, height: 840 } });
      p.setDefaultTimeout(10000);
      const wait = () => p.locator("#busy").waitFor({ state: "hidden" });
      const key = (k) => p.keyboard.press(k);
      const nav = async (k) => {
        await p.locator('nav [data-do="' + k + '"]').press("Enter");
        await wait();
      };
      const focus = async (selector) => {
        if (
          !(await p.evaluate(
            (s) => document.activeElement.matches(s),
            selector,
          ))
        )
          failures.push([
            engine.name(),
            selector,
            await p.evaluate(() => document.activeElement.tagName),
          ]);
      };
      await p.goto(server.url);
      await p.waitForSelector("#range");
      const spoken = await p.locator(".metric").first().ariaSnapshot();
      console.log(engine.name(), spoken.slice(-170));
      if (!/increase|up |higher/i.test(spoken))
        failures.push([engine.name(), "missing trend direction"]);
      await key("Tab");
      await focus(".skip");
      await key("Enter");
      await key("Tab");
      await focus("#range");
      await p.selectOption("#range", "7");
      await wait();
      await focus("#range");
      await p.locator('[data-do="series"]').press("Enter");
      await focus('dialog [data-do="close"]');
      await key("Tab");
      await focus("dialog .scroll");
      await key("Escape");
      await focus('[data-do="series"]');
      await nav("pages");
      await p.locator(".pageLink").first().press("Enter");
      await p.waitForSelector("dialog article");
      await key("Escape");
      await focus(".pageLink");
      await nav("geo");
      await p.focus("#geoRange");
      await p.selectOption("#geoRange", { index: 1 });
      await wait();
      await focus("#geoRange");
      await p.locator('[data-do="geoTab:2"]').press("Enter");
      await p.focus("#refRange");
      await p.selectOption("#refRange", { index: 1 });
      await wait();
      await focus("#refRange");
      await nav("exports");
      assert.equal(
        await p.getByRole("button", { name: /Download CSV for / }).count(),
        3,
      );
      const btn = p.locator('[data-do="download:pages"]');
      const [dl] = await Promise.all([
        p.waitForEvent("download"),
        btn.press("Enter"),
      ]);
      await dl.path();
      await focus('[data-do="download:pages"]');
      assert.equal(await p.isChecked("#full"), false);
      await p.setViewportSize({ width: 390, height: 844 });
      await p.locator('[data-do="menu"]').press("Enter");
      await key("Escape");
      await focus('[data-do="menu"]');
      console.log(engine.name(), "finished");
    } finally {
      await b.close();
    }
  }
} finally {
  server.close();
}
assert.deepEqual(failures, []);
