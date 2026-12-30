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
  recordVideo: process.env.EXTENDED ? undefined : { dir: "test-output", size },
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

  const show = async (caption) => {
    cue(caption);
    await hold(process.env.EXTENDED ? 19500 : 6100);
  };
  await show(
    "Fictional SummitTrail recorded 19,935 clicks on 381,011 impressions. Where should we act?",
  );
  await nav("opportunities");
  await p.waitForSelector(".pageLink");
  await show(
    "Start with hiking boots. A large gap and broad reach put the snippet test first.",
  );
  await p.locator(".pageLink").first().click();
  await p.waitForSelector("dialog article");
  await show(
    "558 clicks from 19,550 impressions. The 1,905 extra clicks are a scenario, not a forecast.",
  );
  await p.keyboard.press("Escape");
  await nav("geo");
  await p.waitForSelector(".geoRing");
  assert.match(await p.innerText("main"), /11 \/ 25/);
  await show(
    "11 of 25 answers cited their target. Only 24 have known brand evidence. 14 mentioned it.",
  );
  await p
    .locator(".geoTable")
    .first()
    .evaluate((el) => el.scrollIntoView({ block: "center" }));
  await show(
    "The same tests yielded 13 hits last period. This small sample cannot measure market share.",
  );
  await click("geoTab:4");
  await click("geoRecord:0");
  await show(
    "Check the simulated boots answer, conditions and reference before interpreting a mention.",
  );
  await p.keyboard.press("Escape");
  await click("geoTab:1");
  await click("diagnose:1");
  await show(
    "A reviewer flagged the checklist layout. This does not establish why it went uncited.",
  );
  await p.keyboard.press("Escape");
  await click("geoTab:2");
  await show(
    "Six referral hosts account for 777 sessions, 25 key events and USD 1,050 recorded revenue.",
  );
  await click("geoTab:3");
  await show(
    "Investigate the checklist. Its 152 referral sessions recorded no events. Verify tracking first.",
  );
  await p
    .locator(".geoTable tr")
    .nth(4)
    .evaluate((el) => el.scrollIntoView({ block: "center" }));
  await show(
    "The checklist earned 567 search clicks. Review the sources in its four uncited answers.",
  );
  await nav("exports");
  await show(
    "Assign the boots test and tracking review. Repeat matched queries and prompts in 28 days.",
  );
  console.log(JSON.stringify({ elapsedMs: Date.now() - start, cues }));
  const end = Date.now() - start;
  writeFileSync(
    process.env.EXTENDED
      ? "test-output/extended.srt"
      : "test-output/rc-walkthrough.srt",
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
  if (video) await video.saveAs("test-output/rc-walkthrough.webm");
  await b.close();
  server.close();
}
