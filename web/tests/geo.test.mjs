import test from "node:test";
import assert from "node:assert/strict";
import {
  sample,
  validate,
  analyzeGeo,
  readRows,
  fields,
  stats,
  period,
  comparable,
  inspect,
  rollup,
  classify,
  rules,
  csv,
  empty,
} from "../src/geo.ts";
import { fictional, project } from "../src/project.ts";
const { inputs, cfg, daily } = fictional();
const site = cfg.site,
  store = sample(site),
  db = project(inputs, cfg, daily);
const current = store.observations.slice(32),
  older = store.observations.slice(0, 32),
  a = current[0];
const report = (s = store, p = db.pages) => analyzeGeo(s, p, "", "");
const check = (rows) => validate("observations", rows, site);
test("fictional sample, distinct prompt denominators and response frequencies", () => {
  const g = report();
  assert.deepEqual(g.stats, {
    n: 25,
    total: 32,
    hits: 11,
    domains: 11,
    mentions: 14,
    known: 24,
    rivals: 8,
    covered: 7,
    prompts: 8,
    none: 9,
  });
  assert.equal(g.prior.hits, 13);
  assert.equal(g.platforms.length, 8);
  assert.equal(g.platforms.find((p) => p.name === "ChatGPT").hits, 2);
  assert.equal(
    g.distribution.find((x) => x.name === "https://ridge.example/field-guide")
      .count,
    8,
  );
  assert.equal(g.rivals[0].count, 8);
  assert.equal(g.observed.sessions, 777);
  assert.equal(g.observed.events, 25);
  assert.equal(g.observed.revenue, 1050);
  assert.equal(g.priorRef.sessions, 690);
});
test("exclude incomplete, unavailable, failed and untested results", () => {
  const missed = current.filter((r) => r.status !== "completed");
  assert.equal(missed.length, 7);
  assert.equal(stats(missed).n, 0);
  assert.equal(stats(missed).hits, 0);
  assert.equal(
    stats([{ ...a, brand: "unknown", competitors: "", citations: "" }]).known,
    0,
  );
  assert.equal(report(empty()).observed.sessions, null);
  assert.equal(report(empty()).prior, null);
});
test("deduplicate attempts across UTC offsets and repeated visible URLs", () => {
  const x = {
    ...a,
    citations: a.target + "|" + a.target + "?utm_medium=email",
    competitors: "",
  };
  const { rows, duplicates } = check([
    x,
    { ...x, timestamp: "2026-06-01T12:00:00+02:00" },
  ]);
  assert.equal(duplicates, 1);
  assert.equal(rows[0].citations, x.target);
  assert.equal(stats(rows).hits, 1);
  assert.equal(
    check([x, { ...x, timestamp: "2026-06-01T12:00:02Z" }]).rows.length,
    2,
  );
  assert.throws(() => check([x, { ...x, brand: "unknown" }]), /Conflicting/);
  const other = { ...x, citations: x.target + "?variant=large" };
  assert.equal(stats([other]).domains, 1);
  assert.equal(stats([other]).hits, 0);
});
test("reject malformed or unsupported evidence instead of counting non-citations", () => {
  for (const bad of [
    { evidence: "" },
    { timestamp: "" },
    { timestamp: "2026-06-03T24:00Z" },
    { timestamp: "2025-03-20T10:00Z" },
    { timestamp: "2026-06-01T10:00" },
    { conditions: "" },
    { status: "invented" },
    { status: "failed" },
    { target: "https://a.example/?token=x" },
    { competitors: "https://invisible.example/" },
    { brand: "maybe" },
  ])
    assert.throws(() => check([{ ...a, ...bad }]));
  assert.throws(
    () =>
      check([a, { ...a, start: "2026-05-31", timestamp: "2026-06-02T10:00Z" }]),
    /overlapping/,
  );
});
test("require equivalent cohorts, including model, conditions, multiplicity and intent", () => {
  assert.ok(comparable(older, current));
  for (const delta of [
    { conditions: "signed in" },
    { model: "" },
    { intent: "other" },
    { prompt: "another" },
    { target: "/other" },
    { platform: "other" },
    { model: "unknown" },
    { status: "failed" },
    { end: "2026-06-27" },
  ])
    assert.equal(
      comparable(older, [{ ...a, ...delta }, ...current.slice(1)]),
      false,
    );
  assert.equal(comparable(older, current.slice(1)), false);
  assert.equal(
    report({
      ...store,
      observations: [...older, { ...a, brand: "unknown" }, ...current.slice(1)],
    }).brandComparable,
    false,
  );
});
test("exact host and referral medium both required", () => {
  const hosts = rules("CHATGPT.COM, chatgpt.com");
  assert.equal(hosts.length, 1);
  for (const [source, medium, want] of [
    ["ChatGPT.com", "Referral", "AI referral"],
    ["chatgpt.com.evil.example", "referral", "Other"],
    ["notchatgpt.com", "referral", "Other"],
    ["chatgpt.com", "organic", "Other"],
    ["google.com", "referral", "Other"],
    ["(direct)", "(none)", "Direct"],
    ["(not set)", "referral", "Unknown"],
  ])
    assert.equal(classify({ source, medium }, hosts), want);
  assert.throws(() => rules("*.example.com"));
  assert.equal(report({ ...store, rules: [] }).observed.sessions, null);
});
test("GA4 conflicts, currencies, missing fields, engagement denominators", () => {
  const row = store.referrals[0],
    next = store.referrals[9];
  const validateRef = (rows) => validate("referrals", rows, site);
  assert.equal(validateRef([row, row]).duplicates, 1);
  for (const x of [
    { sessions: "-1" },
    { currency: "" },
    { engaged_sessions: "3000" },
    { revenue: "invalid" },
  ])
    assert.throws(() => validateRef([{ ...row, ...x }]));
  assert.throws(
    () => validateRef([row, { ...row, sessions: "151" }]),
    /duplicate/,
  );
  assert.throws(
    () => validateRef([row, { ...store.referrals[1], currency: "EUR" }]),
    /currency/,
  );
  assert.equal(rollup([row, { ...next, key_events: "" }]).events, null);
  assert.equal(
    rollup([{ ...next, sessions: "0", engaged_sessions: "0", revenue: "0" }])
      .engagement,
    null,
  );
  assert.equal(rollup([{ ...row, revenue: "0" }]).revenue, 0);
  for (const delta of [
    { currency: "EUR" },
    { scope: "different" },
    { end: "2026-06-20" },
  ])
    assert.equal(comparable([row], [{ ...next, ...delta }], true), false);
});
test("technical indicators cannot imply a citation or a reviewer result", () => {
  const d = inspect({ status_code: 200, inlinks: 0 });
  assert.equal(d.entity, "missing");
  assert.equal(d.inlinks, "0");
  assert.equal(d.crawl, "HTTP 200");
  assert.equal(inspect({}, store.diagnostics[0]).freshness, "unsupported");
  assert.throws(() =>
    validate("diagnostics", [{ ...store.diagnostics[0], evidence: "" }], site),
  );
  const g = report();
  assert.ok(g.pageRows.some((r) => r.state === "Untested" && r.valid === 0));
  assert.ok(
    g.pageRows.some((r) => r.state === "Tested · no citation" && r.valid === 4),
  );
  assert.ok(g.findings.every((x) => x.signal && x.rule && x.action && x.limit));
  assert.ok(g.findings.some((x) => x.signal.includes("567 GSC")));
  assert.ok(
    !report(
      store,
      db.pages.map((p) => ({ ...p, gsc_period: "unknown" })),
    ).findings.some(
      (x) => x.signal.includes("GSC") || x.signal.includes("CTR"),
    ),
  );
});
test("CSV contract and safe formula handling", () => {
  for (const k of Object.keys(fields))
    assert.deepEqual(
      validate(k, readRows(k, csv(k, store[k])), site).rows,
      store[k],
    );
  assert.throws(() => readRows("observations", "a,a\n1,2"));
  assert.match(csv("observations", [{ ...a, prompt: "=1+1" }]), /"'=1\+1"/);
  assert.equal(period(a), "2026-06-01/2026-06-28");
});
