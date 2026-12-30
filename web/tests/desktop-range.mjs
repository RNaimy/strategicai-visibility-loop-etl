// Functional checks on real CSV files. Timings belong in the dedicated performance run.
import { chromium, firefox, webkit } from "playwright";
import { serve } from "./server.mjs";
import assert from "node:assert/strict";
import fs from "node:fs";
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
      p.setDefaultTimeout(60000);
      await p.goto(server.url);
      for (const mode of ["matched", "unmatched"]) {
        await p.waitForSelector("#range");
        await p.click("nav [data-do=imports]");
        const wait = () => p.locator("#busy").waitFor({ state: "hidden" });
        for (const src of ["screaming_frog", "gsc", "ga4"]) {
          await p.setInputFiles(
            "#file-" + src,
            "test-output/" + mode + "-" + src + ".csv",
          );
          await wait();
          assert.equal(await p.innerText("#notice"), "");
        }
        await p.click("[data-do=apply]");
        await wait();
        assert.equal(await p.locator(".value").first().innerText(), "30,000");
        const expected = mode === "matched" ? 10000 : 30000;
        assert.match(
          await p.innerText(".coverageEnd"),
          mode === "matched"
            ? /10,000 of 10,000 matched/
            : /^0 of 30,000 matched/,
        );
        await p.click("nav [data-do=exports]");
        const [dl] = await Promise.all([
          p.waitForEvent("download"),
          p.click("[data-do='download:pages']"),
        ]);
        assert.equal(
          fs
            .readFileSync(await dl.path(), "utf8")
            .trimEnd()
            .split("\n").length - 1,
          expected,
        );
        await p.click("nav [data-do=overview]");
        await p.click("[data-do=reset]");
        await Promise.all([
          p.waitForEvent("load"),
          p.click("dialog [data-do=cancel]"),
        ]);
        await p.waitForSelector("#range");
        assert.equal(await p.locator(".value").first().innerText(), "19,935");
        console.log(
          engine.name(),
          mode,
          expected,
          "page export and reset passed",
        );
      }
    } finally {
      await b.close();
    }
  }
} finally {
  server.close();
}
