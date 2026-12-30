import { chromium, firefox, webkit } from "playwright";
import { serve } from "./server.mjs";
import assert from "node:assert/strict";
import fs from "node:fs";
import { sample, csv, fields } from "../src/geo.ts";
import { fictional } from "../src/project.ts";
const { inputs, cfg } = fictional(),
  examples = sample(cfg.site);
const dir = "test-output/";
fs.mkdirSync(dir, { recursive: true });
for (const k of Object.keys(fields))
  fs.writeFileSync(dir + k + ".csv", csv(k, examples[k]));
for (const [k, v] of Object.entries(inputs))
  fs.writeFileSync(
    dir + k + ".csv",
    [v.header, ...v.rows].map((r) => r.join(",")).join("\r\n"),
  );
const server = await serve(),
  failures = [];
for (const engine of [chromium, firefox, webkit]) {
  if (process.argv[2] && engine.name() !== process.argv[2]) continue;
  const chrome = engine === chromium;
  const b = await engine.launch(
    chrome ? { executablePath: process.env.CHROME || "/usr/bin/chromium" } : {},
  );
  const p = await b.newPage({ viewport: { width: 1440, height: 1000 } });
  p.setDefaultTimeout(9000);
  const click = (k) =>
    p
      .locator('[data-do="' + k + '"]:visible')
      .first()
      .click();
  const wait = () => p.locator("#busy").waitFor({ state: "hidden" });
  const content = () => p.innerText("main");
  const errors = [];
  p.on("pageerror", (e) => errors.push(e.message));
  p.on("request", (r) => {
    if (r.url().startsWith("http") && r.url() !== server.url)
      errors.push("external request");
  });
  async function check(label) {
    assert.ok(
      await p.evaluate(
        () => document.documentElement.scrollWidth <= innerWidth,
      ),
      label + " overflow",
    );
    if (!chrome) return;
    await p.screenshot({ path: dir + label + ".png", fullPage: true });
    const violations = await p.evaluate(async () =>
      (
        await window.axe.run(document, {
          runOnly: {
            type: "tag",
            values: ["wcag2a", "wcag2aa", "wcag21a", "wcag21aa", "wcag22aa"],
          },
        })
      ).violations.map((x) => [x.id, x.nodes[0].target]),
    );
    console.log(label, JSON.stringify(violations));
    if (violations.length) failures.push(label);
  }
  try {
    await p.goto(server.url);
    await p.waitForSelector(".value");
    if (chrome)
      await p.evaluate(
        fs.readFileSync("node_modules/axe-core/axe.min.js", "utf8"),
      );
    await click("geo");
    await p.waitForSelector(".geoRing");
    assert.match(await content(), /11 \/ 25/);
    await check("observatory");
    await click("theme");
    await check("geo-dark");
    await click("theme");
    await p.selectOption("#geoRange", { index: 1 });
    await wait();
    assert.match(await content(), /13 \/ 25/);
    await p.selectOption("#geoRange", { index: 0 });
    await wait();
    await click("geoGuide");
    await click("geoAdvance");
    await check("discoverability");
    await click("diagnose:1");
    await check("inspection");
    await p.keyboard.press("Escape");
    await click("geoAdvance");
    await check("referral-view");
    assert.match(await content(), /777/);
    await click("geoRules");
    await p.fill("#aiRules", "chatgpt.com");
    await click("geoApply");
    await wait();
    assert.match(await content(), /167/);
    await click("geoAdvance");
    await check("geo-actions");
    const action = p.waitForEvent("download");
    await click("geoFindings");
    assert.match(
      fs.readFileSync(await (await action).path(), "utf8"),
      /567 GSC clicks/,
    );
    await click("geoAdvance");
    await click("geoRecord:0");
    await check("response");
    await p.keyboard.press("Escape");
    await click("geoAdvance");
    for (const [width, height] of [
      [820, 1100],
      [390, 844],
      [320, 800],
    ]) {
      await p.setViewportSize({ width, height });
      for (let i = 0; i < 5; i++) {
        await click("geoTab:" + i);
        await check("geo-" + width + "-" + i);
      }
    }
    await p.setViewportSize({ width: 1440, height: 1000 });
    await click("geoBlank");
    await wait();
    await click("geoEntry");
    await check("manual");
    const row = examples.observations[0];
    for (const [k, v] of Object.entries(row)) {
      const el = p.locator('[name="' + k + '"]');
      if (["status", "brand"].includes(k)) await el.selectOption(v);
      else await el.fill(k === "evidence" ? "" : v);
    }
    await p.locator("#geoForm button").click();
    await p.waitForSelector("#geoError:not(:empty)");
    await p.fill("[name=evidence]", "E-1");
    await p.locator("#geoForm button").click();
    await wait();
    await p.waitForSelector("[data-do='geoRecord:0']");
    assert.match(await content(), /Observations · 1/);
    const file = (k) => p.locator('[data-geo="' + k + '"]');
    await file("observations").setInputFiles({
      name: "bad.csv",
      mimeType: "text/csv",
      buffer: Buffer.from("invalid,header\na,b"),
    });
    await wait();
    assert.match(await p.innerText("#notice"), /template/);
    assert.match(await content(), /Observations · 1/);
    for (const k of Object.keys(fields)) {
      await file(k).setInputFiles(dir + k + ".csv");
      await wait();
    }
    const dl = p.waitForEvent("download");
    await click("geoSave:observations");
    const saved = await dl;
    assert.match(
      fs.readFileSync(await saved.path(), "utf8"),
      /Fictional exercise/,
    );
    await click("geoTab:3");
    assert.doesNotMatch(await content(), /567 GSC clicks/);
    await click("imports");
    for (const k of Object.keys(inputs)) {
      await p.setInputFiles("#file-" + k, dir + k + ".csv");
      await wait();
    }
    await p.fill("#gsc0", "2026-06-01");
    await p.fill("#gsc1", "2026-06-28");
    await click("apply");
    await wait();
    await click("geo");
    await wait();
    await click("geoTab:4");
    await file("observations").setInputFiles(dir + "observations.csv");
    await wait();
    await click("geoTab:3");
    assert.match(await content(), /567 GSC clicks/);
    assert.deepEqual(errors, []);
    console.log(engine.name(), b.version(), "PASS");
  } catch (e) {
    console.log(engine.name(), String(e).slice(0, 500));
    failures.push(engine.name());
  } finally {
    await b.close();
  }
}
server.close();
if (failures.length) {
  console.log(failures);
  process.exitCode = 1;
}
