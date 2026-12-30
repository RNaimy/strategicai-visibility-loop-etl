import test from "node:test";
import assert from "node:assert/strict";
import {
  anchors,
  expected,
  normalize,
  schema,
  metric,
  analytics,
  search,
  score,
  crawl,
  reconcile,
  mapping,
} from "../src/engine.ts";
import {
  download,
  fictional,
  project,
  table,
  parseCSV,
  metrics,
  safe,
} from "../src/project.ts";
const total = (rows, k) =>
  k === "ctr"
    ? total(rows, "clicks") / total(rows, "impressions")
    : rows.reduce((a, r) => a + r[k], 0);
const { site, scoring } = schema.defaults,
  points = anchors(scoring.curve);
const base = { ...site, base_url: "https://shop.test" };
const r = { clicks: "1", impressions: "100", position: "4" };
const estimate = (rows, changes = {}) =>
  score(
    { ...search(rows), url: "https://shop.test/a" },
    { ...scoring, ...changes },
    points,
    true,
  );
test("continuous anchors without fallback", () => {
  for (let i = 100; i <= 5000; i++) assert.ok(expected(i / 100, points) > 0);
  for (const [p, v] of [
    [1, 0.3],
    [2.8, 0.16],
    [3, 0.15],
    [4, 0.095],
    [5, 0.095],
    [20, 0.015],
    [50, 0.006],
  ])
    assert.ok(Math.abs(expected(p, points) - v) < 1e-12);
  for (const p of [0, 50.01, NaN]) assert.equal(expected(p, points), null);
  for (const curve of [
    {},
    { 1: 0.3, 3: 0.1 },
    { "1-2": 0.2, 2: 0.1 },
    { "2-1": 1 },
    { 1: 2 },
  ])
    assert.throws(() => anchors(curve));
});
test("boundary eligibility", () => {
  for (const [p, i, ok] of [
    [1, 5, true],
    [2, 4, false],
    [20, 5, true],
    [20.01, 5, false],
    [0, 5, false],
  ]) {
    assert.equal(
      estimate([{ ...r, position: String(p), impressions: String(i) }])
        .score_reason === "eligible",
      ok,
    );
  }
});
test("relevance changes priority only", () => {
  const out = estimate([{ ...r, position: "2" }], {
    relevance: { "https://shop.test/a": 2 },
  });
  assert.equal(out.priority_score, 37.6);
  assert.equal(out.missed_clicks, 18.8);
  assert.equal(estimate([{ ...r, clicks: "90" }]).missed_clicks, 0);
});
test("weighted observations have the same denominator", () => {
  for (const other of [
    { position: "" },
    { impressions: "0", clicks: "0" },
    { impressions: "" },
  ])
    assert.equal(search([r, { ...r, position: "8", ...other }]).position, 4);
  assert.equal(
    search([r, { ...r, impressions: "300", position: "8" }]).position,
    7,
  );
  assert.equal(estimate([r, { ...r, position: "" }]).missed_clicks, null);
});
test("missing and invalid counts never become activity", () => {
  for (const v of ["nan", "inf", "1.1", "-1", "2,3", "101", ""])
    assert.equal(estimate([{ ...r, clicks: v }]).missed_clicks, null);
  assert.equal(search([]).clicks_state, "source_absent");
  assert.equal(search([{}, {}]).clicks_state, "unavailable");
  assert.equal(search([{ ...r, clicks: "0" }]).ctr, 0);
  assert.equal(
    estimate([{ ...r, ctr: "15%" }]).score_reason,
    "review reported CTR",
  );
});
test("explicit percentages", () => {
  for (const ctr of ["5,2 %", "0.052", "5.2%"])
    assert.ok(Math.abs(metric({ ctr }, "ctr")[0] - 0.052) < 1e-12);
  assert.equal(metric({ clicks: "1,000" }, "clicks")[0], 1000);
});
test("GA4 definitions and partitions", () => {
  const a = {
    sessions: "1",
    engaged_sessions: "1",
    users: "5",
    avg_engagement_time: "10",
    engagement_per_session: "10",
    key_events: "2",
    conversions: "5",
    revenue: "1.5",
  };
  const rows = [a, { ...a, sessions: "3", engagement_per_session: "30" }];
  assert.equal(analytics(rows).sessions, null);
  assert.equal(analytics(rows, true).revenue, null);
  const out = analytics(rows, true, "USD");
  for (const [k, v] of Object.entries({
    sessions: 4,
    engagement_rate: 0.5,
    users: null,
    engagement_per_session: 25,
    avg_engagement_time: null,
    key_events: 4,
    conversions: 10,
    revenue: 3,
  }))
    assert.equal(out[k], v);
  for (const sessions of ["0", "", "-1"])
    assert.equal(analytics([{ ...a, sessions }]).engagement_rate, null);
});
test("five schema states", () => {
  for (const [row, v] of [
    [{}, "source_unavailable"],
    [{ schema_types: "" }, "not_evaluated"],
    [{ schema_types: "Article" }, "present"],
    [{ schema_status: "absent" }, "absent"],
    [{ schema_status: "invalid" }, "invalid"],
    [{ schema_types: "Product", schema_status: "absent" }, "not_evaluated"],
  ])
    assert.equal(crawl([row]).schema_status, v);
});
test("URL policy and tracking", () => {
  for (const u of ["/A", "https://SHOP.test/A#b", "/A?utm_source=x"])
    assert.equal(normalize(u, base), "https://shop.test/A");
  for (const u of [
    "/A/",
    "/A?id=1",
    "/a",
    "http://shop.test/A",
    "//www.shop.test/A",
  ])
    assert.notEqual(normalize(u, base), "https://shop.test/A");
  for (const u of [
    "",
    "/A",
    "bad",
    "http://",
    "https://x.test/#/route",
    "https://x.test?token=x",
    "https://a/%ZZ",
  ])
    assert.equal(normalize(u, site), null);
  assert.equal(
    normalize("/a?x=1&utm_t=y&x=2", base),
    "https://shop.test/a?x=1&x=2",
  );
});
test("CSV preview, mapping and malformed records", () => {
  assert.throws(() => parseCSV('a,b\n"broken'));
  assert.throws(() => table("gsc", [["url"]]));
  assert.equal(mapping("gsc", ["url", "Top pages"]).url, undefined);
  assert.equal(
    table("gsc", parseCSV('Top pages,Clicks\n/a,"1,000"')).rows[0][1],
    "1,000",
  );
  const d = fictional();
  d.inputs.gsc.map.clicks = d.inputs.gsc.map.url;
  assert.throws(() => reconcile(d.inputs, d.cfg));
});
test("demo daily totals, matching and export hygiene", async () => {
  for (const n of [7, 14, 28]) {
    const d = fictional(n),
      db = project(d.inputs, d.cfg, d.daily);
    for (const key of metrics)
      assert.equal(total(d.daily.slice(n), key), db.summary.totals[key]);
    assert.equal(db.summary.matched, 40);
    assert.equal(db.summary.rejected, 1);
    assert.equal(db.summary.held, 2);
    db.pages[0].url += "?secret=x";
    assert.ok(
      !(await download(db, "pages", false).text()).includes("?secret="),
    );
  }
  for (const x of ["=x", " -1", "@x", "+x", "\tvalue", "\n=1"])
    assert.equal(safe(x), "'" + x);
  assert.equal(safe(-1), -1);
});
test("missing denominators do not imply impossible ratios", () => {
  const d = fictional();
  for (const [source, key] of [
    ["gsc", "impressions"],
    ["ga4", "sessions"],
  ]) {
    const input = d.inputs[source];
    input.rows[0][input.map[key]] = "";
    const row = project(d.inputs, d.cfg).ledger.find(
      (e) => e.source === source,
    );
    assert.ok(row.quality.includes(key + " missing"));
    assert.doesNotMatch(row.quality, /exceed|conflicts with counts/);
  }
});
test("overview does not add page sessions or unverified visits", () => {
  const { inputs, cfg } = fictional();
  cfg.confirmed = false;
  assert.equal(project(inputs, cfg).summary.totals.sessions, null);
  cfg.confirmed = true;
  assert.equal(project(inputs, cfg).summary.totals.sessions, 29658);
  inputs.ga4.header[0] = "Page path";
  assert.equal(project(inputs, cfg).summary.totals.sessions, null);
});

test("private SEO exports withhold rejected credentials and default to redacted URLs", async () => {
  const { inputs, cfg } = fictional();
  const base = "https://summittrail.example/shop/lightweight-hiking-boots";
  for (const [src, input] of Object.entries(inputs)) {
    const row = input.rows.find((r) => r[input.map.url] === base);
    row[input.map.url] = base + "?variant=privateExample#fragmentExample";
    if (src === "screaming_frog") row[input.map.canonical] = row[input.map.url];
  }
  inputs.gsc.rows.push([base + "?access_token=testOnlyValue", "1", "10", "4"]);
  inputs.gsc.rows.push([
    "https://invalid:dummyPass@shop.example/",
    "1",
    "10",
    "4",
  ]);
  const db = project(inputs, cfg);
  assert.equal(db.summary.rejected, 3);
  for (const k of ["pages", "actions", "validation", "executive"]) {
    const redacted = await download(db, k, false).text();
    assert.doesNotMatch(
      redacted,
      /privateExample|fragmentExample|testOnlyValue|dummyPass/,
    );
    const full = await download(db, k, true).text();
    assert.doesNotMatch(full, /testOnlyValue|dummyPass/);
    if (k === "validation") assert.match(full, /privateExample/);
  }
});
