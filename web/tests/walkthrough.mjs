import { chromium } from "playwright";
import { serve } from "./server.mjs";
import { writeFileSync } from "node:fs";
import assert from "node:assert/strict";
const server = await serve();
const b = await chromium.launch({
  executablePath: process.env.CHROME || "/usr/bin/chromium",
});
const size = { width: 1360, height: 800 };
const ctx = await b.newContext({
  viewport: size,
  recordVideo: { dir: "test-output", size },
});
const p = await ctx.newPage(),
  video = p.video(),
  start = Date.now();
const cues = [];
const cue = (caption) => cues.push([Date.now() - start, caption]);
const hold = (ms) => p.waitForTimeout(ms);
const click = (k) =>
  p
    .locator('[data-do="' + k + '"]:visible')
    .first()
    .click();
const nav = (k) => p.locator('nav [data-do="' + k + '"]').click();
const stamp = (t) => new Date(t).toISOString().slice(11, 23).replace(".", ",");
try {
  await p.goto(server.url);
  await p.waitForSelector(".value");
  cue(
    "Which pages deserve attention? Start with 48 fictional pages from SummitTrail.",
  );
  await hold(5400);
  await click("validation");
  await p.waitForSelector("#filter");
  await p.selectOption("#filter", "held");
  cue(
    "Two GA4 rows are on hold. Check for overlapping sessions before adding them.",
  );
  await hold(5400);
  await nav("opportunities");
  await p.waitForSelector(".gain");
  cue("Compare the modeled click opportunity with the separate action points.");
  await hold(5400);
  await p.locator(".pageLink").first().click();
  await p.waitForSelector("dialog article");
  cue(
    "Inspect the observed CTR, assumed benchmark and limitations on one page.",
  );
  await hold(6300);
  await p.locator("dialog [data-do=settings]").click();
  cue(
    "Test your own priorities. More effort reduces points without changing the click estimate.",
  );
  await hold(3800);
  await p.selectOption("#effort", "3");
  await hold(3100);
  await click("recalc");
  await p.waitForSelector("dialog article");
  cue(
    "The page now has a higher effort penalty. Its modeled traffic stays the same.",
  );
  await hold(5200);
  await p.keyboard.press("Escape");
  await nav("business");
  await p.waitForSelector("#results table");
  cue(
    "GA4 covers all channels here. These outcomes cannot be attributed to organic search.",
  );
  await hold(5600);
  await click("below");
  await p.waitForSelector("td:text-is('Below target')");
  await p.locator("#results").scrollIntoViewIfNeeded();
  cue(
    "Review landing pages below three key events per 100 sessions. Verify tracking first.",
  );
  await hold(5800);
  await nav("business");
  await p.locator(".signals summary").click();
  await p.locator(".signals details").scrollIntoViewIfNeeded();
  cue(
    "Explore three teaching examples, including a tracking outage that prevents a conclusion.",
  );
  await hold(6200);
  await nav("exports");
  await hold(1000);
  cue(
    "Download the executive review, action plan and validation evidence locally.",
  );
  await hold(3800);
  const dl = p.waitForEvent("download");
  await click("download:executive");
  const html = await (await dl).path();
  await p.route(server.url + "report", (route) =>
    route.fulfill({ contentType: "text/html", path: html }),
  );
  await p.goto(server.url + "report");
  assert.match(await p.innerText("main"), /Executive review/);
  cue(
    "The exported report explains coverage, assumptions and next steps for decision makers.",
  );
  await hold(4400);
  await p.locator("section").first().scrollIntoViewIfNeeded();
  await hold(3300);
  const end = Date.now() - start;
  writeFileSync(
    "test-output/walkthrough.srt",
    cues
      .map(
        ([t, line], i) =>
          i +
          1 +
          "\n" +
          stamp(t) +
          " --> " +
          stamp(cues[i + 1]?.[0] ?? end) +
          "\n" +
          line +
          "\n",
      )
      .join("\n"),
  );
} finally {
  await ctx.close();
  await video.saveAs("test-output/walkthrough.webm");
  await b.close();
  server.close();
}
