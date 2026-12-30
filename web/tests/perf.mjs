import { chromium } from "playwright";
import { serve } from "./server.mjs";
import fs from "node:fs";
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
const server = await serve();
const stress = process.env.STRESS === "1";
try {
  for (const n of stress
    ? Array(Number(process.env.RUNS || 1)).fill(10000)
    : [20, 1000, 10000]) {
    const b = await chromium.launch({
      executablePath: process.env.CHROME || "/usr/bin/chromium",
    });
    try {
      const page = await b.newPage({ viewport: { width: 1440, height: 960 } });
      const base = rss(process.pid);
      let peak = base;
      const timer = setInterval(
        () => (peak = Math.max(peak, rss(process.pid))),
        120,
      );
      try {
        await page.goto(server.url);
        await page.waitForSelector("h1");
        const ready = await page.evaluate(() => performance.now());
        await page.click("nav [data-do=imports]");
        const before = rss(process.pid);
        const workers = new Set(page.workers());
        page.on("worker", (worker) => workers.add(worker));
        const renderer = await page.context().newCDPSession(page);
        const heap = async () =>
          Math.round(
            ((await renderer.send("Runtime.getHeapUsage")).usedSize /
              1024 /
              1024) *
              10,
          ) / 10;
        const heapBefore = await heap();
        const result = await page.evaluate(
          async ({ n, stress }) => {
            const rows = [
              [
                "screaming_frog",
                "Address,Status Code,Title 1",
                "200,Backpacking",
              ],
              ["gsc", "Top pages,Clicks,Impressions,Position", "3,150,4.8"],
              [
                "ga4",
                "Landing page,Sessions,Engaged sessions,Key events",
                "42,24,2",
              ],
            ];
            const files = rows.map(([src, head, tail]) => [
              src,
              new File(
                [
                  [
                    head,
                    ...Array.from(
                      { length: n },
                      (_, i) =>
                        "https://demo.example/item/" +
                        (stress ? src + "/" : "") +
                        i +
                        "," +
                        tail,
                    ),
                  ].join("\n"),
                ],
                src + ".csv",
                { type: "text/csv" },
              ),
            ]);
            const wait = async () => {
              while (!document.querySelector("#busy").hidden)
                await new Promise(requestAnimationFrame);
            };
            const gaps = [],
              tasks = [];
            new PerformanceObserver((list) => {
              for (const e of list.getEntries())
                tasks.push([Math.round(e.startTime), Math.round(e.duration)]);
            }).observe({ type: "longtask" });
            let phase = "preview",
              last = performance.now(),
              start = last,
              frames = 0,
              worst = 0,
              stop = false;
            function sample(t) {
              if (stop) return;
              frames++;
              if (t - last > 50)
                gaps.push([
                  phase,
                  Math.round(last),
                  Math.round(t - last),
                  document.querySelector("#stage")?.textContent,
                ]);
              worst = Math.max(worst, t - last);
              last = t;
              requestAnimationFrame(sample);
            }
            requestAnimationFrame(sample);
            for (const [key, file] of files) {
              const dt = new DataTransfer();
              dt.items.add(file);
              const f = document.getElementById("file-" + key);
              f.files = dt.files;
              f.dispatchEvent(new Event("change", { bubbles: true }));
              await wait();
            }
            phase = "analysis";
            const mapped = performance.now();
            document.querySelector("[data-do=apply]").click();
            await wait();
            await new Promise(requestAnimationFrame);
            stop = true;
            return {
              gaps,
              tasks,
              preview: mapped - start,
              analysis: performance.now() - mapped,
              frames,
              worst,
              observed: document.querySelector(".value")?.textContent,
              warning: document.querySelector("#notice").textContent,
            };
          },
          { n, stress },
        );
        assert.equal(
          result.observed,
          (3 * n).toLocaleString("en-US"),
          result.warning,
        );
        const importPeak = peak,
          heapAfter = await heap();
        await page.click("nav [data-do=exports]");
        const start = Date.now();
        const dl = page.waitForEvent("download", { timeout: 90000 });
        await page.click("[data-do='download:pages']");
        const file = await dl;
        const bytes = fs.statSync(await file.path()).size;
        const exportMs = Date.now() - start,
          exportPeak = Math.max(peak, rss(process.pid));
        const heapExport = await heap();
        const previousWorkers = [...workers];
        await page.click("nav [data-do=overview]");
        await page.click("[data-do=reset]");
        await page.click("dialog [data-do=cancel]");
        await page.waitForSelector("#range");
        await page.waitForTimeout(2000);
        assert.ok(
          previousWorkers.length &&
            previousWorkers.every((w) => !page.workers().includes(w)),
        );
        const heapReset = await heap();
        const resetDeltaMiB = Math.round((rss(process.pid) - before) / 1024);
        console.log(
          JSON.stringify({
            stress,
            heapBefore,
            heapAfter,
            heapExport,
            heapReset,
            workerReplaced: true,
            exportMs,
            resetDeltaMiB,
            bytes,
            withExportMiB: Math.round((exportPeak - before) / 1024),
            n,
            cold: ready,
            baselineMiB: Math.round(base / 1024),
            importDeltaMiB: Math.round((importPeak - before) / 1024),
            ...result,
          }),
        );
      } finally {
        clearInterval(timer);
      }
    } finally {
      await b.close();
    }
  }
} finally {
  server.close();
}
