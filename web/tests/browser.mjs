import { chromium, firefox, webkit } from "playwright";
import assert from "node:assert/strict";
import fs from "node:fs";
import { serve } from "./server.mjs";
const server = await serve();
const failures = [];
const axe = fs.readFileSync("node_modules/axe-core/axe.min.js", "utf8");
const out = "test-output/";
const engines = process.argv[2]
  ? [process.argv[2]]
  : ["chromium", "firefox", "webkit"];
try {
  for (const name of engines) {
    const b = await { chromium, firefox, webkit }[name].launch(
      name === "chromium"
        ? { executablePath: process.env.CHROME || "/usr/bin/chromium" }
        : {},
    );
    try {
      const p = await b.newPage({
        viewport: { width: 1440, height: 1000 },
        colorScheme: "light",
      });
      p.setDefaultTimeout(7000);
      const issues = [],
        network = [];
      p.on("pageerror", (e) => issues.push(e.message.slice(0, 200)));
      p.on("request", (r) => {
        if (r.url().startsWith("http") && r.url() !== server.url)
          network.push(r.url().slice(0, 40));
      });
      await p.goto(server.url);
      await p.waitForSelector(".value");
      const click = async (key) =>
        p
          .locator('[data-do="' + key + '"]:visible')
          .first()
          .click();
      const nav = async (key) => {
        if (!(await p.locator("nav").isVisible())) await click("menu");
        await p
          .locator(':is(nav,.mobile) [data-do="' + key + '"]:visible')
          .click();
      };
      const wait = () => p.locator("#busy").waitFor({ state: "hidden" });
      const check = async (label, screenshot = true) => {
        assert.equal(
          await p.evaluate(
            () => document.documentElement.scrollWidth > innerWidth + 1,
          ),
          false,
          label + " overflows",
        );
        if (name === "chromium" && screenshot)
          await p.screenshot({ path: out + label + ".png", fullPage: true });
        if (
          name === "chromium" &&
          [
            "desktop",
            "business",
            "priorities",
            "business-mobile",
            "dark",
            "imports",
            "overview-mobile",
            "page",
            "list",
            "exports",
            "validation",
            "mapping",
          ].includes(label)
        ) {
          const violations = await p.evaluate(async () => {
            const a = await window.axe.run(document, {
              runOnly: {
                type: "tag",
                values: [
                  "wcag2a",
                  "wcag2aa",
                  "wcag21a",
                  "wcag21aa",
                  "wcag22aa",
                ],
              },
            });
            return a.violations.map((v) => [
              v.id,
              v.nodes.slice(0, 3).map((n) => n.target),
            ]);
          });
          console.log("axe", label, JSON.stringify(violations));
          if (violations.length) failures.push(label);
        }
      };
      if (name === "chromium") await p.evaluate(axe);
      assert.equal(await p.locator(".value").first().innerText(), "19,935");
      await check("desktop");
      await p.keyboard.press("Tab");
      assert.equal(
        await p.evaluate(() => document.activeElement.className),
        "skip",
      );
      await p.keyboard.press("Enter");
      await p.keyboard.press("Tab");
      assert.equal(await p.evaluate(() => document.activeElement.id), "range");
      await click("theme");
      await check("dark");
      await click("theme");
      await p.selectOption("#range", "7");
      await wait();
      assert.notEqual(await p.locator(".value").first().innerText(), "19,935");
      await click("trend:impressions");
      await click("series");
      await p.keyboard.press("Escape");
      await p.selectOption("#range", "28");
      await wait();
      await click("tour");
      await click("step");
      await p.waitForSelector("#results table");
      await check("validation");
      await p.selectOption("#filter", "held");
      await p.waitForFunction(
        () => document.querySelectorAll("#results tbody tr").length === 2,
      );
      await click("step");
      await p.waitForSelector(".pageLink");
      await check("list");
      const top = await p.locator(".gain").first().textContent();
      await p.locator(".pageLink").first().focus();
      await p.keyboard.press("Enter");
      await p.locator("dialog[open]").waitFor();
      await check("page");
      await p.locator("dialog [data-do=settings]").click();
      await check("priorities");
      await p.fill("#weight", "2");
      await click("recalc");
      await p.waitForSelector("dialog article");
      assert.match(await p.locator("dialog").innerText(), /2× relevance/);
      await p.keyboard.press("Escape");
      assert.equal(await p.locator(".gain").first().textContent(), top);
      await click("step");
      await p.waitForSelector(".pageLink");
      await click("step");
      await check("exports");
      await click("step");
      await nav("business");
      await p.waitForSelector("#results table");
      await check("business");
      await click("below");
      await p.waitForSelector("td:text-is('Below target')");
      await click("settings");
      await p.fill("#factor-effort", "2");
      await p.fill("#target", "5");
      await click("recalc");
      await wait();
      await p.waitForSelector("h2:has-text('below target')");
      await nav("exports");
      const report = p.waitForEvent("download");
      await click("download:executive");
      const reportText = fs.readFileSync(await (await report).path(), "utf8");
      assert.match(reportText, /Inconclusive/);
      assert.match(reportText, /USD/);
      if (name === "chromium")
        fs.writeFileSync(out + "executive.html", reportText);
      await nav("overview");
      for (const [width, height, label] of [
        [820, 1100, "tablet"],
        [390, 844, "mobile"],
        [320, 800, "narrow"],
      ]) {
        await p.setViewportSize({ width, height });
        await check("overview-" + label, width !== 320);
        for (const v of [
          "opportunities",
          "business",
          "pages",
          "exports",
          "imports",
          "overview",
        ]) {
          await nav(v);
          if (v === "business") await p.waitForSelector("#results table");
          if (v === "pages" || v === "opportunities") {
            await p.waitForSelector(".pageLink");
            await p.locator(".pageLink").first().click();
            await p.locator("dialog[open]").waitFor();
            await check("detail-" + label, width === 390 && v === "pages");
            await p.keyboard.press("Escape");
          }
          await check(v + "-" + label, width !== 320 && v !== "overview");
        }
      }
      await p.setViewportSize({ width: 1440, height: 960 });
      await nav("imports");
      await check("imports");
      await click("apply");
      assert.match(await p.locator("#notice").innerText(), /three/);
      const input = async (src, content) => {
        await p.setInputFiles(
          "#file-" + src,
          content.endsWith(".xlsx")
            ? out + content
            : {
                name: src + ".csv",
                mimeType: "text/csv",
                buffer: Buffer.from(content),
              },
        );
        await wait();
      };
      await input("ga4", "formula.xlsx");
      assert.match(await p.locator("#notice").innerText(), /formulas/);
      await input("ga4", "sample.xlsx");
      await input("gsc", 'url,clicks,impressions,position\n"broken,2,1');
      assert.match(await p.locator("#notice").innerText(), /quotes/);
      await input(
        "gsc",
        "Destination,clicks,impressions,position\n/one,2,500,4.5\n/two,,100,3\nbad,1,100,2",
      );
      await p.selectOption('[data-map="gsc:url"]', "0");
      await input(
        "screaming_frog",
        "Address,Title 1,Status Code\n/one,=1+1,200\n/two,<img src=x onerror=alert(1)>,404",
      );
      await p.fill("#base", "https://shop.example");
      await p.fill("#gsc0", "2026-02-01");
      await click("apply");
      assert.match(await p.locator("#notice").innerText(), /period/);
      await p.fill("#gsc1", "2026-02-28");
      await p.selectOption("#channel", "All channels");
      await p.selectOption("#dimension", "Page");
      await p.check("#confirmed");
      await click("apply");
      await wait();
      assert.match(await p.locator("#notice").innerText(), /dimension/);
      await p.selectOption("#dimension", "Landing page");
      await p.check("#confirmed");
      await check("mapping");
      await click("apply");
      await wait();
      assert.equal(await p.locator(".value").first().innerText(), "2");
      assert.equal(await p.locator(".value").last().innerText(), "3");
      await check("custom");
      await nav("business");
      await p.waitForSelector("td:text-is('4')");
      assert.match(
        await p.locator("main").innerText(),
        /Keep sources separate/,
      );
      await nav("opportunities");
      await click("settings");
      await p.check("#enabled");
      await click("recalc");
      await wait();
      await p.waitForSelector(".gain");
      assert.equal(await p.locator(".gain").first().innerText(), "+44.5");
      await nav("exports");
      for (const key of ["actions", "validation", "pages"]) {
        const dl = p.waitForEvent("download");
        await click("download:" + key);
        const file = await dl;
        const text = fs.readFileSync(await file.path(), "utf8");
        assert.ok(text.includes("https://shop.example/one"));
        if (key === "pages") assert.ok(text.includes("'=1+1"));
        if (key === "validation") assert.match(text, /rejected/);
        if (key === "actions") assert.match(text, /44.5/);
      }
      await nav("overview");
      await click("reset");
      await p.locator("dialog [data-do=cancel]").click();
      await p.waitForSelector("#range");
      assert.equal(await p.locator(".value").first().innerText(), "19,935");
      await nav("imports");
      const reloaded = p.waitForEvent("load");
      await p.evaluate(() => {
        const input = document.querySelector("#file-gsc"),
          dt = new DataTransfer();
        dt.items.add(
          new File(["URL,Clicks\\n" + "/a,1\\n".repeat(85000)], "large.csv"),
        );
        input.files = dt.files;
        input.dispatchEvent(new Event("change", { bubbles: true }));
        if (document.querySelector("#busy").hidden)
          throw Error("Missing progress indicator");
        document.querySelector("#busy button").click();
      });
      await reloaded;
      await p.waitForSelector("#range");
      assert.equal(await p.locator(".value").first().innerText(), "19,935");
      assert.deepEqual(network, []);
      assert.deepEqual(issues, []);
      console.log(name, b.version(), "PASS");
    } catch (e) {
      console.log(name, e.stack.slice(0, 650));
      failures.push(name);
    } finally {
      await b.close();
    }
  }
} finally {
  server.close();
}
if (failures.length) {
  console.error("Failures", failures);
  process.exitCode = 1;
}
