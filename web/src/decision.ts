import type { Page, Settings } from "./engine.ts";
export const weights = {
  traffic: 1,
  severity: 1,
  evidence: 1,
  freshness: 1,
  effort: 1,
};
export const labelsForWeights = {
  traffic: "Click opportunity",
  severity: "Technical severity",
  evidence: "Evidence discount",
  freshness: "Age discount",
  effort: "Effort penalty",
};
export const examples = [
  [
    "Successful",
    "Boots guide",
    "CTR rose from 2% to 3% on 10,000 impressions in each 28-day window. Position stayed near four. Keep monitoring query mix.",
  ],
  [
    "Unsuccessful",
    "Daypacks",
    "Engagement fell from 260 of 500 sessions to 215 of 500 after a layout test. Check device mix and review the change.",
  ],
  [
    "Inconclusive",
    "Trail maps",
    "The next window recorded no key events during a tracking outage. Repair measurement before comparing outcomes.",
  ],
];
export function scope(cfg: Settings, header: string) {
  const kind = /landing/i.test(header)
    ? "Landing page"
    : /page path|page location/i.test(header)
      ? "Page"
      : "Unknown";
  const dim = cfg.dimension || kind;
  if (dim !== "Unknown" && kind !== "Unknown" && dim !== kind)
    throw Error(
      "GA4 dimension conflicts with the mapped URL header. Check the source.",
    );
  const aligned = !!cfg.periods.gsc && cfg.periods.gsc === cfg.periods.ga4;
  const channel = cfg.channel || "Unspecified";
  const verified =
    !!cfg.confirmed && dim !== "Unknown" && channel !== "Unspecified";
  const compare = verified && aligned;
  const note =
    channel +
    " · " +
    dim +
    " · " +
    (verified ? "Definitions confirmed" : "Definitions or scope unconfirmed") +
    " · " +
    (aligned ? "Matching periods" : "Periods differ or are unknown") +
    ". " +
    (compare ? "Compare side by side only." : "Keep sources separate.") +
    " GA4 outcomes cannot be attributed to GSC clicks.";
  return { dim, channel, verified, compare, note };
}
export function business(p: Page, verified: boolean) {
  const conflict =
    p.reported_engagement_rate_state === "invalid" ||
    (p.engagement_rate != null &&
      p.reported_engagement_rate != null &&
      Math.abs(p.engagement_rate - p.reported_engagement_rate) >
        0.000100000001);
  const rate =
    verified && p.sessions > 0 && p.key_events != null
      ? (100 * p.key_events) / p.sessions
      : null;
  const engagement =
    verified && !conflict && p.engagement_rate_state === "derived"
      ? p.engagement_rate
      : null;
  return { rate, engagement, conflict };
}
export function points(
  clicks: number,
  severity: number,
  relevance: number,
  coverage: number,
  age: number | null,
  effort: number,
  w = weights,
) {
  const traffic = Math.min(60, clicks) * w.traffic;
  const technical = 10 * severity * w.severity;
  const evidence = 1 - ((1 - coverage) * w.evidence) / 2;
  const fresh =
    age === null ? 1 : 1 - (Math.min(age / 180, 1) * w.freshness) / 4;
  const cost = 1 + (effort * w.effort) / 2;
  const score =
    ((10 + traffic + technical) * relevance * evidence * fresh) / cost;
  return { traffic, technical, evidence, fresh, cost, score };
}
export function factors(p: Page, a: Page, cfg: Settings) {
  const ga = a.kind === "Outcomes",
    tech = a.kind === "Technical",
    review = a.kind === "Evidence";
  const severity = !tech
    ? 0
    : a.title.includes("structured")
      ? 1
      : p.status_code >= 400
        ? 3
        : 2;
  const end = (ga ? p.ga4_period : tech || review ? null : p.gsc_period)?.split(
    "/",
  )[1];
  const age =
    cfg.asOf && end
      ? Math.round((Date.parse(cfg.asOf) - Date.parse(end)) / 86400000)
      : null;
  if (age !== null && (!Number.isFinite(age) || age < 0))
    throw Error("Use a review date on or after the reporting periods.");
  const coverage = ga
    ? [p.sessions, p.event_density, p.valid_engagement]
    : tech
      ? [p.status_code, p.indexability || null]
      : review
        ? [p.clicks, p.impressions, p.status_code, p.sessions]
        : [p.clicks, p.impressions, p.position];
  const fraction = coverage.filter((x) => x != null).length / coverage.length;
  const effort = cfg.efforts?.[p.url] ?? 0;
  const f = points(
    a.kind === "CTR" ? p.missed_clicks : 0,
    severity,
    p.business_relevance,
    fraction,
    age,
    effort,
    cfg.weights,
  );
  const explanation =
    "(10 + " +
    f.traffic.toFixed(2) +
    " traffic + " +
    f.technical +
    " severity) × " +
    p.business_relevance +
    " relevance × " +
    f.evidence.toFixed(3) +
    " evidence (" +
    Math.round(fraction * coverage.length) +
    "/" +
    coverage.length +
    ") × " +
    f.fresh.toFixed(3) +
    " freshness (" +
    (age === null ? "age unknown" : age + " days") +
    ") ÷ " +
    f.cost +
    " effort (" +
    (effort || "unset") +
    ").";
  return { points: Number(f.score.toFixed(6)), explanation };
}
