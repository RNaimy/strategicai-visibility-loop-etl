import { readFileSync } from "node:fs";
import assert from "node:assert/strict";
import { reconcile, schema, mapping } from "../src/engine.ts";
import fixtures from "../../contracts/cases-1.1.json" with { type: "json" };
const cases = readFileSync(0, "utf8")
  .trim()
  .split("\n")
  .map((x) => JSON.parse(x));
const oracle = cases.pop();
assert.equal(cases.length, fixtures.cases.length + 1);
let checks = 0;
function compare(a, b, msg) {
  checks++;
  if (typeof a === "number" && typeof b === "number" && !Number.isInteger(b))
    assert.ok(
      Math.abs(a - b) <=
        schema.absoluteTolerance + schema.relativeTolerance * Math.abs(b),
      msg + " " + a + " vs " + b,
    );
  else assert.equal(a, b, msg);
}
for (const { files, name, want, cfg, demo, pages, ledger } of cases) {
  const inputs = Object.fromEntries(
    Object.entries(files).map(([src, [header, ...rows]]) => [
      src,
      { header, rows, map: mapping(src, header) },
    ]),
  );
  const out = reconcile(inputs, cfg, demo);
  for (const [key, value] of Object.entries(want))
    for (const source of [pages, out.pages])
      compare(source[0][key], value, name + " expected " + key);
  for (const [ref, actual, keys] of [
    [pages, out.pages, schema.page],
    [ledger, out.ledger, schema.record],
  ]) {
    assert.equal(ref.length, actual.length);
    ref.forEach((row, i) => {
      for (const k of keys)
        compare(actual[i][k], row[k], name + " " + i + " " + k);
    });
  }
}
import spec from "../../contracts/decision-1.0.json" with { type: "json" };
import { business, points } from "../src/decision.ts";
import { analytics } from "../src/engine.ts";
spec.priority.forEach(({ input, expected }, i) => {
  compare(points(...input).score, expected, "priority TS " + i);
  compare(oracle.scores[i], expected, "priority Python " + i);
});
spec.business.forEach(({ input, expected }, i) => {
  const [sessions, engaged_sessions, key_events, verified, engagement_rate] =
    input;
  const row = Object.fromEntries(
    Object.entries({ sessions, engaged_sessions, key_events, engagement_rate })
      .filter(([, v]) => v != null)
      .map(([k, v]) => [k, String(v)]),
  );
  const result = business(analytics([row]), verified);
  expected.forEach((v, j) => {
    compare([result.rate, result.engagement][j], v, "business TS " + i);
    compare(oracle.rates[i][j], v, "business Python " + i);
  });
});
console.log(
  cases.length +
    " engine cases and " +
    (spec.priority.length + spec.business.length) +
    " decision cases, " +
    checks +
    " comparisons passed.",
);
