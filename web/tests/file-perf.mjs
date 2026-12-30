// Isolate synthetic input generation from the renderer. Retest in one tab.
import { chromium } from "playwright";
import { serve } from "./server.mjs";
import fs from "node:fs";
import { writeFileSync, mkdtempSync } from "node:fs";
import { tmpdir } from "node:os";
import assert from "node:assert/strict";
function rss(root) {
  const tree = {},
    memory = {};
  for (const pid of fs.readdirSync("/proc").filter((x) => /^\d+$/.test(x))) {
    try {
      const st = fs.readFileSync("/proc/" + pid + "/status", "utf8");
      const parent = st.match(/PPid:\s+(\d+)/)[1];
      (tree[parent] ??= []).push(pid);
      memory[pid] = Number(st.match(/VmRSS:\s+(\d+)/)?.[1] || 0);
    } catch {}
  }
  const visit = (p) =>
    (memory[p] || 0) + (tree[p] || []).reduce((n, x) => n + visit(x), 0);
  return visit(root);
}
const dir = mkdtempSync(tmpdir() + "/sal-fixture-");
const names = [];
const matched = process.env.MATCHED === "1";
const n = Number(process.env.ROWS || 10000);
for (const [key, header, tail] of [
  ["screaming_frog", "Address,Status Code,Title 1", "200,Backpacking"],
  ["gsc", "Top pages,Clicks,Impressions,Position", "3,150,4.8"],
  ["ga4", "Landing page,Sessions,Engaged sessions,Key events", "42,24,2"],
]) {
  names.push(key);
  writeFileSync(
    dir + "/" + key + ".csv",
    [
      header,
      ...Array.from(
        { length: n },
        (_, i) =>
          "https://demo.example/item/" +
          (matched ? "" : key + "/") +
          i +
          "," +
          tail,
      ),
    ].join("\n"),
  );
}
const server = await serve();
const browser = await chromium.launch({
  executablePath: process.env.CHROME || "/usr/bin/chromium",
});
try {
  const page = await browser.newPage({
    viewport: { width: 1440, height: 960 },
  });
  await page.goto(server.url);
  const session = await page.context().newCDPSession(page);
  const heap = async () =>
    Math.round(
      ((await session.send("Runtime.getHeapUsage")).usedSize / 1048576) * 10,
    ) / 10;
  await page.waitForSelector("#range");
  const base = rss(process.pid);
  // Compare activity with the same renderer sitting idle.
  const idleGap = await page.evaluate(async () => {
    let last = performance.now(),
      start = last,
      worst = 0;
    while (last - start < 2000) {
      const t = await new Promise(requestAnimationFrame);
      worst = Math.max(worst, t - last);
      last = t;
    }
    return worst;
  });

  const delta = () => Math.round((rss(process.pid) - base) / 1024);
  for (let run = 1; run <= 3; run++) {
    const worker = page.workers()[0];
    assert.ok(worker);
    const closed = page.waitForEvent("worker").then((w) => w !== worker);
    const terminated = new Promise((resolve) =>
      worker.once("close", () => resolve(true)),
    );

    await page.waitForSelector("#range");
    await page.click("nav [data-do=imports]");
    await page.evaluate(() => {
      let last = performance.now();
      window.stats = { worst: 0, tasks: [], frames: 0, stage: "" };
      new PerformanceObserver((list) => {
        for (const e of list.getEntries())
          stats.tasks.push(Math.round(e.duration));
      }).observe({ type: "longtask" });
      function sample(t) {
        stats.frames++;
        if (t - last > stats.worst)
          stats.stage = document.querySelector("#stage").textContent;
        stats.worst = Math.max(stats.worst, t - last);
        last = t;
        requestAnimationFrame(sample);
      }
      requestAnimationFrame(sample);
    });
    const start = Date.now();
    for (const key of names) {
      await page.setInputFiles("#file-" + key, dir + "/" + key + ".csv");
      await page.locator("#busy").waitFor({ state: "hidden" });
    }
    await page.click("[data-do=apply]");
    await page.waitForSelector(".value");
    assert.equal(
      await page.locator(".value").first().innerText(),
      (3 * n).toLocaleString("en-US"),
    );
    const result = {
      idleGap,
      run,
      n,
      matched,
      ms: Date.now() - start,
      ...(await page.evaluate(() => window.stats)),
    };
    const fmt = (n) => n.toLocaleString("en-US");
    assert.match(
      await page.innerText(".coverageEnd"),
      new RegExp(
        fmt(matched ? n : 0) + " of " + fmt(matched ? n : 3 * n) + " matched",
      ),
    );
    const imported = delta();
    await page.click("nav [data-do=exports]");
    const [file] = await Promise.all([
      page.waitForEvent("download"),
      page.click("[data-do='download:pages']"),
    ]);
    const exported = delta();
    const lineCount =
      fs
        .readFileSync(await file.path(), "utf8")
        .trimEnd()
        .split("\n").length - 1;
    assert.equal(lineCount, matched ? n : 3 * n);
    await page.click("nav [data-do=overview]");
    await page.click("[data-do=reset]");
    await Promise.all([
      page.waitForEvent("load"),
      page.click("dialog [data-do=cancel]"),
    ]);
    await page.waitForSelector("#range");
    assert.ok(
      (await closed) && (await terminated) && page.workers().length === 1,
    );
    assert.equal(await page.locator(".value").first().innerText(), "19,935");
    await page.waitForTimeout(2000);
    console.log(
      JSON.stringify({
        ...result,
        imported,
        exported,
        lineCount,
        reset: delta(),
        heap: await heap(),
        workerClosed: true,
      }),
    );
  }
  await page.waitForTimeout(10000);
  console.log(JSON.stringify({ matched, idle: delta(), heap: await heap() }));
  // Diagnostic only. The application never requests garbage collection.
  await session.send("HeapProfiler.collectGarbage");
  await page.waitForTimeout(1000);
  console.log(JSON.stringify({ matched, postGC: delta(), heap: await heap() }));
} finally {
  await browser.close();
  server.close();
}
