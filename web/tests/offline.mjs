import { firefox, webkit } from "playwright";
import { pathToFileURL } from "node:url";
import assert from "node:assert/strict";
for (const engine of [firefox, webkit]) {
  const b = await engine.launch();
  try {
    const context = await b.newContext({ offline: true });
    const p = await context.newPage();
    p.on("pageerror", (e) => console.error(e.message.slice(0, 180)));
    await p.goto(pathToFileURL("dist/index.html").href);
    await p.waitForSelector("h1", { timeout: 8000 });
    assert.equal(await p.locator(".value").first().innerText(), "19,935");
    await p.locator("nav [data-do=pages]").click();
    await p.locator(".pageLink").first().click();
    await p.waitForSelector("dialog article");
    await p.keyboard.press("Escape");
    await p.click("nav [data-do=geo]");
    await p.waitForSelector(".geoRing");
    assert.match(await p.innerText("main"), /11 \/ 25/);
    await p.click("[data-do='geoTab:2']");
    assert.match(await p.innerText("main"), /777/);
    console.log(engine.name(), "offline file OK");
  } catch (e) {
    console.error(engine.name(), e.message.slice(0, 260));
    process.exitCode = 1;
  } finally {
    await b.close();
  }
}
