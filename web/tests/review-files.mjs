import { chromium, firefox, webkit } from "playwright";
import { serve } from "./server.mjs";
import assert from "node:assert/strict";
const server = await serve();
try {
  for (const engine of [chromium, firefox, webkit]) {
    const b = await engine.launch(
      engine === chromium
        ? { executablePath: process.env.CHROME || "/usr/bin/chromium" }
        : {},
    );
    try {
      const p = await b.newPage({ viewport: { width: 1440, height: 960 } });
      await p.goto(server.url);
      await p.waitForSelector(".value");
      await p.click("nav [data-do=imports]");
      const wait = () => p.locator("#busy").waitFor({ state: "hidden" });
      const choose = async (src, file) => {
        await p.setInputFiles("#file-" + src, "test-output/" + file);
        await wait();
        return p.innerText("#notice");
      };
      assert.match(await choose("ga4", "over-limit.xlsx"), /too large/);
      assert.match(await choose("gsc", "over-limit.csv"), /10,000/);
      assert.match(await choose("gsc", "broken.csv"), /quotes/);
      for (const src of ["screaming_frog", "gsc", "ga4"])
        assert.equal(
          await choose(src, src + (src === "ga4" ? ".xlsx" : ".csv")),
          "",
        );
      await p.fill("#base", "https://summittrail.example");
      await p.fill("#currency", "USD");
      for (const src of ["gsc", "ga4"]) {
        await p.fill("#" + src + "0", "2026-06-01");
        await p.fill("#" + src + "1", "2026-06-28");
      }
      await p.selectOption("#channel", "All channels");
      await p.selectOption("#dimension", "Landing page");
      await p.check("#confirmed");
      await p.click("[data-do=apply]");
      await wait();
      assert.match(await p.innerText("main"), /40 of 48 matched/);
      assert.equal(await p.locator(".value").first().innerText(), "19,935");
      await p.click("nav [data-do=business]");
      assert.match(await p.innerText("main"), /29,658/);
      console.log(engine.name(), "review files, rejection and recovery passed");
    } finally {
      await b.close();
    }
  }
} finally {
  server.close();
}
