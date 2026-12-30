import { chromium } from "playwright";
import { serve } from "./server.mjs";
import { writeFileSync } from "node:fs";
import assert from "node:assert/strict";
import { fictional, project, download } from "../src/project.ts";
import { sample, analyzeGeo } from "../src/geo.ts";
const dir = "test-output/";
const server = await serve();
const b = await chromium.launch({
  executablePath: process.env.CHROME || "/usr/bin/chromium",
});
try {
  const p = await b.newPage({ viewport: { width: 1440, height: 960 } });
  p.setDefaultTimeout(15000);
  await p.goto(server.url);
  const nav = (k) => p.click('nav [data-do="' + k + '"]');
  const wait = () => p.locator("#busy").waitFor({ state: "hidden" });
  const main = () => p.innerText("main");
  const capture = {};
  await p.waitForSelector(".value");
  for (const days of [7, 14, 28]) {
    await p.selectOption("#range", String(days));
    await wait();
    const { inputs, cfg, daily } = fictional(days);
    const db = project(inputs, cfg, daily);
    capture[days] = { ...db, text: await main() };
    if (days === 28) {
      capture.geo = analyzeGeo(sample(cfg.site), db.pages, "", "");
      for (const k of ["executive", "pages", "actions", "validation"])
        writeFileSync(
          dir + "review-" + k + (k === "executive" ? ".html" : ".csv"),
          await download(db, k, false).text(),
        );
    }
  }
  await nav("business");
  await p.waitForSelector("#results table");
  capture.business = await main();
  for (const view of ["business", "pages", "opportunities"]) {
    await nav(view);
    const records = [];
    for (;;) {
      await p.waitForSelector("#results .pageLink");
      const table = await p.$("#results table");
      records.push(
        ...(await p
          .locator("#results tbody tr")
          .evaluateAll((rows) =>
            rows.map((r) => [
              r.querySelector(".pageLink").title,
              r.innerText.match(/\d+\.\d+%/)?.[0] ?? null,
            ]),
          )),
      );
      if (await p.locator("#results [data-do=next]").isDisabled()) break;
      await p.click("#results [data-do=next]");
      await p.waitForFunction((t) => !t.isConnected, table);
    }
    capture[view + "Rows"] = records;
  }
  await nav("geo");
  await p.waitForSelector(".geoRing");
  capture.obs = await main();
  await p.click('[data-do="geoTab:2"]');
  await p.waitForSelector("#refRange");
  capture.ref = await main();
  writeFileSync(dir + "audit.json", JSON.stringify(capture));
  for (const [width, height] of [
    [820, 1100],
    [390, 844],
  ]) {
    await p.setViewportSize({ width, height });
    await p.screenshot({
      path: dir + "default-referrals-" + width + ".png",
      fullPage: true,
    });
  }
  await p.setViewportSize({ width: 1440, height: 960 });
  await nav("imports");
  const upload = async (name, buffer, key = "gsc") => {
    await p.setInputFiles("#file-" + key, {
      name,
      mimeType: "application/octet-stream",
      buffer,
    });
    await wait();
    return p.innerText("#notice");
  };
  for (const [name, file] of [
    ["empty.csv", Buffer.alloc(0)],
    ["wrong.xls", Buffer.from("x")],
    ["large.csv", Buffer.alloc(5000001)],
    ["bad.csv", Buffer.from('URL,Clicks\n"broken,3')],
    ["over.csv", Buffer.from("URL,Clicks\n" + "/a,2\n".repeat(10001))],
    ["bad.xlsx", Buffer.from("corrupt")],
  ]) {
    const msg = await upload(name, file);
    assert.ok(msg);
    console.log(name, msg.slice(0, 100));
  }
  for (const [k, h, t] of [
    ["gsc", "Top pages,Clicks,Impressions,Position", "4,500,5"],
    ["ga4", "Landing page,Sessions", "42"],
    ["screaming_frog", "Address,Status Code", "200"],
  ]) {
    const body = Array.from(
      { length: 10000 },
      (_, i) => "https://demo.example/" + i + "," + t,
    );
    assert.equal(
      await upload(k + ".csv", Buffer.from([h, ...body].join("\n")), k),
      "",
    );
  }
  await p.click("[data-do=apply]");
  await p.locator("#stage", { hasText: "Matching URLs" }).waitFor();
  const previous = p.workers()[0];
  const start = Date.now();
  await p.locator("#busy button").press("Enter");
  await p.waitForSelector("#range");
  assert.equal(await p.locator(".value").first().innerText(), "19,935");
  assert.ok(
    previous && !p.workers().includes(previous) && p.workers().length === 1,
  );
  console.log(
    "Keyboard cancel during matching to restored project ms",
    Date.now() - start,
  );
  const phone = await b.newPage({
    hasTouch: true,
    viewport: { width: 390, height: 844 },
  });
  await phone.goto(server.url);
  await phone.waitForSelector(".value");
  await phone.click('[data-do="menu"]');
  await phone.click('.mobile [data-do="imports"]');
  for (const [count, expected] of [
    [2001, true],
    [2000, false],
  ]) {
    await phone.setInputFiles("#file-gsc", {
      name: "sample.csv",
      mimeType: "text/csv",
      buffer: Buffer.from("URL,Clicks\n" + "/x,4\n".repeat(count)),
    });
    await phone.locator("#busy").waitFor({ state: "hidden" });
    assert.equal(
      (await phone.innerText("#notice")).includes("2,000"),
      expected,
    );
  }
  console.log("Touch limit rejection and recovery passed");
} finally {
  await b.close();
  server.close();
}
