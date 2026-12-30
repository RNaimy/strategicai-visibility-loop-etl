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
    "Which pages are visible in organic search, cited in answers or receiving referrals?",
  );
  await hold(5000);
  await nav("geo");
  await p.waitForSelector(".geoRing");
  assert.match(await p.innerText("main"), /11 \/ 25/);
  cue(
    "SummitTrail is fictional. Eleven of 25 completed answers cite the exact target URL.",
  );
  await hold(6200);
  await p
    .locator(".geoRing")
    .evaluate((el) => el.scrollIntoView({ block: "center" }));
  cue(
    "Count failed, incomplete and untested records separately from answers with no citations.",
  );
  await hold(5900);
  await p
    .locator(".geoTable")
    .first()
    .evaluate((el) => el.scrollIntoView({ block: "center" }));
  cue(
    "The same completed tests ran in both periods. Citation frequency fell eight percentage points.",
  );
  await hold(6000);
  await click("geoTab:1");
  await hold(1000);
  await click("diagnose:1");
  cue(
    "The backpacking page has an extractability issue. This cannot explain why it went uncited.",
  );
  await hold(6300);
  await p.keyboard.press("Escape");
  await click("geoTab:2");
  cue(
    "GA4 recorded 777 referral sessions from the configured AI sources in June.",
  );
  await hold(5000);
  await click("geoRules");
  cue(
    "Require an exact hostname and referral medium. Direct and unknown visits stay separate.",
  );
  await hold(4800);
  await p.keyboard.press("Escape");
  await click("geoTab:3");
  cue(
    "Combine evidence only when the dates and URL match. Each investigation explains its limits.",
  );
  await hold(5700);
  await p
    .locator(".geoTable tr")
    .nth(4)
    .evaluate((el) => el.scrollIntoView({ block: "center" }));
  cue(
    "The checklist earned 567 clicks. Compare its four uncited answers with the sources shown.",
  );
  await hold(5100);
  await click("geoTab:4");
  await hold(1000);
  await click("geoRecord:0");
  cue(
    "Inspect the prompt, conditions and evidence reference before drawing a conclusion.",
  );
  await hold(5500);
  await p.keyboard.press("Escape");
  await click("geoBlank");
  await click("geoEntry");
  cue(
    "Start a separate local study by recording a real observation or importing a prepared CSV.",
  );
  await hold(5000);
  const end = Date.now() - start;
  writeFileSync(
    "test-output/geo-walkthrough.srt",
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
  await video.saveAs("test-output/geo-walkthrough.webm");
  await b.close();
  server.close();
}
