import test from "node:test";
import assert from "node:assert/strict";
import { business, scope, points, factors } from "../src/decision.ts";
import {
  fictional,
  project,
  actions,
  download,
  parseCSV,
} from "../src/project.ts";
function demo() {
  const { inputs, cfg, daily } = fictional();
  return project(inputs, cfg, daily);
}
test("landing scope, GA4 outcomes and exposure", () => {
  const db = demo(),
    b = db.summary.bi;
  assert.equal(b.sessions, 29658);
  assert.equal(b.revenue, 60426);
  assert.equal(b.events, 1398);
  assert.equal(b.weak, 11);
  assert.equal(b.engaged, 17934);
  assert.equal(b.sessionN, 44);
  assert.deepEqual([...new Set(db.plan.map((a) => a.kind))].sort(), [
    "CTR",
    "Content",
    "Evidence",
    "Links",
    "Outcomes",
    "Ranking",
    "Technical",
  ]);
  assert.equal(db.plan[0].priority_rank, 1);
  assert.equal(
    db.pages[db.plan[0].id].missed_clicks,
    Math.max(...db.pages.map((p) => p.missed_clicks ?? 0)),
  );
});
test("period mismatch, page scope, unconfirmed metrics and currency", () => {
  let { cfg, inputs, daily } = fictional();
  cfg.periods.gsc = null;
  assert.equal(scope(cfg, "Landing page").compare, false);
  cfg.dimension = "Page";
  assert.throws(() => project(inputs, cfg, daily), /dimension/);
  inputs.ga4.header[0] = "Page location";
  assert.equal(project(inputs, cfg, daily).summary.bi.sessionN, 0);
  cfg.confirmed = false;
  const db = project(inputs, cfg, daily);
  assert.equal(
    db.plan.some((a) => a.kind === "Outcomes"),
    false,
  );
  assert.equal(db.summary.bi.eligible, 0);
  cfg.confirmed = true;
  cfg.dimension = "Landing page";
  inputs.ga4.header[0] = "Landing page";
  cfg.aggregation.currency = null;
  assert.equal(project(inputs, cfg, daily).summary.bi.revenueN, 0);
});
test("negative and boundary cases in engagement and event rules", () => {
  const p = {
    sessions: 100,
    key_events: 3,
    event_density: 3,
    target: 3,
    valid_engagement: 0.5,
  };
  const count = (p) => actions(p).filter((a) => a.kind === "Outcomes").length;
  assert.equal(count(p), 0);
  assert.equal(count({ ...p, event_density: 2.99, valid_engagement: 0.49 }), 2);
  assert.equal(count({ ...p, sessions: 99, event_density: 0 }), 0);
  assert.equal(count({ ...p, event_density: null }), 0);
  assert.equal(
    business(
      {
        engagement_rate: 0.5,
        reported_engagement_rate: 0.51,
        engagement_rate_state: "derived",
      },
      true,
    ).engagement,
    null,
  );
  assert.equal(business({ sessions: 1, key_events: 2 }, true).rate, 200);
});
test("missing link evidence, redirects and canonical conflicts suppress linking", () => {
  const p = {
    inlinks: 3,
    status_code: 200,
    indexability: "Indexable",
    impressions: 1000,
  };
  const link = (x) => actions(x).some((a) => a.kind === "Links");
  assert.ok(link(p));
  for (const delta of [
    { inlinks: null },
    { status_code: 301 },
    { canonical_state: "different" },
    { impressions: 999 },
    { indexability: "Non-indexable" },
  ])
    assert.ok(!link({ ...p, ...delta }));
});
test("priorities change independently of estimated clicks", () => {
  const d = fictional();
  const db = project(d.inputs, d.cfg, d.daily);
  const row = db.pages[db.plan[0].id];
  d.cfg.efforts = { [row.url]: 3 };
  const next = project(d.inputs, d.cfg, d.daily);
  assert.notEqual(next.plan[0].id, row.id);
  assert.equal(next.pages[row.id].missed_clicks, row.missed_clicks);
  assert.equal(points(20, 0, 1, 1, null, 0).score, 30);
  assert.throws(
    () => factors(row, db.plan[0], { ...d.cfg, asOf: "2025-01-01" }),
    /review date/,
  );
});
test("report privacy, CSV chunk boundaries and teaching examples", async () => {
  const db = demo();
  db.summary.top[0].url = "https://a.example/<script>?secret=yes";
  const report = await download(db, "executive", false).text();
  assert.ok(!report.includes("<script>") && !report.includes("secret=yes"));
  assert.match(report, /Inconclusive/);
  db.summary.demo = false;
  assert.doesNotMatch(
    await download(db, "executive", false).text(),
    /Inconclusive/,
  );
  db.plan = Array(1025).fill(db.plan[0]);
  const csv = parseCSV(await download(db, "actions", false).text());
  assert.equal(csv.length, 1026);
  assert.ok(csv[0].includes("explanation"));
});
test("excess rows fail before reconciliation", () =>
  assert.throws(() => parseCSV("a,b\n" + "1,2\n".repeat(10001)), /10,000/));
