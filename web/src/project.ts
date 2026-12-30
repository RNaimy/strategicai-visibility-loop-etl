import { limits } from "./limits.ts";
import { business, scope, factors, examples } from "./decision.ts";
import Papa from "papaparse";
import {
  metric,
  mapping,
  reconcile,
  schema,
  sources,
  type Page,
  type Input,
  type Settings,
  type Inputs,
  type Source,
} from "./engine.ts";
export const labels = {
  screaming_frog: "Screaming Frog",
  gsc: "Google Search Console",
  ga4: "Google Analytics 4",
};
export function parseCSV(text: string, small = false) {
  const cap = limits(small);
  if (text.includes("\0")) throw Error("Use a UTF-8 CSV file.");
  const rows: string[][] = [];
  let cells = 0;
  Papa.parse<string[]>(text.replace(/^\uFEFF/, ""), {
    delimiter: ",",
    skipEmptyLines: true,
    step({ data, errors }) {
      if (errors.length) throw Error("Check the CSV quotes and separators.");
      if (!rows.length && data[0]?.startsWith("#")) return;
      if (
        rows.length > cap.rows ||
        data.length > 100 ||
        (rows.length > 0 && (cells += data.length) > cap.cells)
      )
        throw Error(cap.guide + " Split by matching URL groups.");
      rows.push(data);
    },
  });
  return rows;
}
export function table(src: Source, rows: string[][], small = false): Input {
  const cap = limits(small);
  while (rows.length && rows[0][0]?.startsWith("#")) rows.shift();
  const header = rows.shift()?.map((h) => h.trim()) || [];
  if (
    header.length < 2 ||
    header.some((h) => !h || h.length > 256) ||
    !rows.length
  )
    throw Error(
      "Use nonempty headers up to 256 characters, at least two columns and one data row.",
    );
  if (
    header.length > 100 ||
    rows.length > cap.rows ||
    rows.some((r) => r.length > 100) ||
    rows.reduce((n, r) => n + r.length, 0) > cap.cells
  )
    throw Error(cap.guide);
  return { header, map: mapping(src, header), rows };
}
export const metrics = ["clicks", "impressions", "ctr", "key_events"];
const add = (arr: number[]) => arr.reduce((a, b) => a + b, 0);
function totals(pages: Page[]) {
  const out: Page = {};
  for (const k of [...metrics, "sessions", "conversions"]) {
    const values = pages.filter(
      (p) => p[k] != null && (k !== "ctr" || p.ctr_state === "derived"),
    );
    out[k + "_count"] = values.length;
    out[k] = !values.length
      ? null
      : k === "ctr"
        ? add(values.map((p) => p.clicks)) /
          add(values.map((p) => p.impressions))
        : add(values.map((p) => p[k]));
  }
  return out;
}
const slugs =
  "lightweight-hiking-boots backpacking-checklist waterproof-jackets daypacks trail-running-shoes tent-buying-guide sleeping-bags camp-kitchens hydration-packs avalanche-safety rain-pants climbing-gear hiking-socks summit-series headlamps first-aid-kits base-layers alpine-tents down-jackets trail-maps water-filters hiking-shorts gloves multi-tools stoves duffel-bags treks camp-chairs fleece hiking-sandals trail-nutrition poles solar-chargers winter-hiking gaiters navigation outdoor-watches ultralight-packs kids-boots helmets snowshoes camp-lighting bivy-sacks repair-kits gift-cards shipping exchanges store-locator".split(
    " ",
  );
export function fictional(days = 28) {
  const cfg: Settings = structuredClone(schema.defaults);
  const host = "https://summittrail.example";
  cfg.site.base_url = host;
  cfg.confirmed = true;
  cfg.channel = "All channels";
  cfg.asOf = "2026-06-30";
  cfg.aggregation.currency = "USD";
  const period =
    "2026-06-" + String(29 - days).padStart(2, "0") + "/2026-06-28";
  cfg.periods = { gsc: period, ga4: period };
  const crawl = [
    [
      "Address",
      "Title 1",
      "Status Code",
      "Inlinks",
      "Crawl depth",
      "Indexability",
      "Schema status",
      "Canonical",
    ],
  ];
  const gsc = [["Top pages", "Clicks", "Impressions", "Position"]];
  const ga4 = [
    [
      "Landing page",
      "Sessions",
      "Engaged sessions",
      "Key events",
      "Total revenue",
    ],
  ];
  const wave = [
    0.71, 0.85, 0.78, 0.92, 0.82, 0.72, 0.86, 0.8, 0.96, 0.94, 1.09, 0.98, 0.87,
    0.92, 0.99, 0.87, 1.15, 1.09, 1.21, 1.1, 1.04, 1.2, 1.14, 1.32, 1.22, 1.35,
    1.29, 1.45,
  ];
  const old = [
    0.66, 0.57, 0.72, 0.62, 0.76, 0.67, 0.59, 0.68, 0.72, 0.83, 0.67, 0.75,
    0.66, 0.79, 0.72, 0.92, 0.85, 0.81, 0.96, 0.83, 0.71, 0.88, 0.94, 0.85,
    0.92, 0.87, 1.02, 0.95,
  ];
  const daily: Page[] = Array.from({ length: 56 }, () => ({
    clicks: 0,
    impressions: 0,
    key_events: 0,
  }));
  slugs.forEach((slug, i) => {
    const url = host + (i % 3 === 1 ? "/guides/" : "/shop/") + slug;
    const title = slug
      .split("-")
      .map((t) => t[0].toUpperCase() + t.slice(1))
      .join(" ");
    const pos = [3.4, 5.7, 4.2, 7.4, 8.8, 9.4][i] ?? 2 + ((i * 37) % 171) / 10;
    let clicks = 0,
      impressions = 0,
      sessions = 0,
      engaged = 0,
      events = 0;
    for (let j = 0; j < 56; j++) {
      const t = j % 28,
        level = j < 28 ? old[t] : wave[t];
      const imp = Math.floor(
        (i < 6 ? 660 - i * 52 : 70 + ((i * 101) % 340)) *
          (0.36 + level * 0.68 + 0.07 * Math.cos(t + i)),
      );
      const c = Math.floor(
        imp *
          (i < 6
            ? 0.028 + i * 0.003
            : i % 4 === 0
              ? 0.021
              : 0.07 + 0.025 * Math.sin(i)) *
          level *
          (1 + 0.08 * Math.sin(t * 0.9 + i * 0.2)),
      );
      const sess = Math.round(c * 1.27 + 4);
      const e =
        i === 10
          ? 0
          : Math.floor(
              sess * (0.025 + (i % 4) * 0.016) +
                (Math.cos(i * 1.3 + j * 4) + 1) * 0.42,
            );
      const d = daily[j];
      if (i !== 41 && i !== 42 && i !== 45) {
        d.impressions += imp;
        d.clicks += c;
      }
      if (i !== 43 && i !== 44 && i !== 46 && i !== 40) d.key_events += e;
      if (j >= 56 - days) {
        clicks += c;
        impressions += imp;
        sessions += sess;
        engaged += Math.round(sess * (0.45 + (i % 5) * 0.08));
        events += e;
      }
    }
    if (i < 46)
      crawl.push([
        url,
        title,
        i === 17 ? "404" : "200",
        String(i % 7 === 0 ? 2 : 11 + i),
        String(i % 7 === 0 ? 5 : 2),
        i === 18 ? "Non-indexable" : "Indexable",
        i === 13
          ? "absent"
          : i === 20
            ? "invalid"
            : i % 3 === 0
              ? ""
              : "present",
        i === 24 ? host + "/shop/stoves" : url,
      ]);
    if (![41, 42, 45].includes(i))
      gsc.push([
        url,
        String(clicks),
        String(impressions),
        i === 39 ? "" : String(pos),
      ]);
    if (![43, 44, 46, 40].includes(i))
      ga4.push([
        url,
        String(sessions),
        String(engaged),
        String(events),
        String(events * (22 + (i % 8) * 5)),
      ]);
    if (i === 40)
      ga4.push([url, "12", "7", "1", "23"], [url, "6", "2", "0", "0"]);
  });
  ga4.push(["(not set)", "9", "5", "0", "0"]);
  for (const d of daily) d.ctr = d.clicks / d.impressions;
  return {
    inputs: {
      screaming_frog: table("screaming_frog", crawl),
      gsc: table("gsc", gsc),
      ga4: table("ga4", ga4),
    },
    cfg,
    daily: daily.slice(-days * 2),
  };
}
export type Action = {
  kind: string;
  title: string;
  evidence: string;
  why: string;
  measure: string;
  limit: string;
};
export function actions(p: Page): Action[] {
  const result: Action[] = [];
  function push(
    kind: string,
    title: string,
    evidence: string,
    why: string,
    measure: string,
    limit: string,
  ) {
    result.push({ kind, title, evidence, why, measure, limit });
  }
  if (p.priority_rank)
    push(
      "CTR",
      p.impressions >= 1000
        ? "High reach · Improve snippet"
        : "Improve search snippet",
      p.impressions +
        " impressions · CTR " +
        (p.ctr * 100).toFixed(2) +
        "% vs. " +
        (p.expected_ctr * 100).toFixed(2) +
        "% assumed",
      "Positive click gap after the buffer. High reach starts at 1,000 impressions. Check the main queries and test a title that matches their intent.",
      "Compare clicks and CTR at similar positions.",
      "The position curve is illustrative. Query mix can explain the gap. Verify indexability before editing.",
    );
  if (p.status_code >= 300 || p.indexability?.toLowerCase() === "non-indexable")
    push(
      "Technical",
      "Check indexability",
      [p.status_code, p.indexability].filter(Boolean).join(" · "),
      "Status at least 300 or explicit non-indexable. Verify the intended response and crawl directives before promoting this URL.",
      "Recrawl and check indexing.",
      "Redirects and exclusions can be intentional.",
    );
  if (["absent", "invalid"].includes(p.schema_status))
    push(
      "Technical",
      "Review structured data",
      "Schema reported " + p.schema_status,
      "Validate applicable markup on the live page.",
      "Check the next validation report.",
      "Markup is optional for many pages.",
    );
  if (
    p.position_state === "observed" &&
    p.position > 10 &&
    p.position <= 20 &&
    p.impressions >= 1000
  )
    push(
      "Ranking",
      "Review search intent",
      "Position " +
        p.position.toFixed(1) +
        " with " +
        p.impressions +
        " impressions",
      "Position above 10 through 20 with at least 1,000 impressions. Compare the page with query needs and update missing information.",
      "Track position and clicks by query.",
      "Average position can hide segment differences.",
    );
  if (
    p.status_code === 200 &&
    p.indexability?.toLowerCase() === "indexable" &&
    !["different", "unresolved"].includes(p.canonical_state) &&
    p.inlinks != null &&
    p.inlinks < 4 &&
    p.impressions >= 1000
  )
    push(
      "Links",
      "Add relevant internal links",
      p.inlinks + " inlinks and " + p.impressions + " impressions",
      "Under four inlinks on an indexable 200 page with at least 1,000 impressions. Look for useful contextual links from related pages.",
      "Recrawl and review inlinks and clicks.",
      "Crawl coverage affects link counts.",
    );
  if (
    p.impressions >= 1000 &&
    p.position_state === "observed" &&
    p.position >= 4 &&
    p.position <= 10 &&
    p.ctr_state === "derived" &&
    !p.ctr_conflict &&
    p.ctr < 0.03
  )
    push(
      "Content",
      "Investigate query fit",
      p.impressions +
        " impressions · position " +
        p.position.toFixed(1) +
        " · CTR " +
        (100 * p.ctr).toFixed(2) +
        "%",
      "At least 1,000 impressions, position 4–10 and CTR below 3%. Inspect query intent, headings and coverage.",
      "Compare query clicks and position over equal windows.",
      "Low CTR alone cannot establish a content problem.",
    );
  if (
    p.sessions >= 100 &&
    p.valid_engagement != null &&
    p.valid_engagement < 0.5
  )
    push(
      "Outcomes",
      "Review engagement",
      p.engaged_sessions + " engaged of " + p.sessions + " GA4 sessions",
      "Below 50% with at least 100 sessions. Check device mix and page usability.",
      "Track engaged sessions divided by sessions.",
      "Channel and landing mix can change this ratio.",
    );
  if (
    p.sessions >= 100 &&
    p.event_density != null &&
    p.event_density < p.target
  )
    push(
      "Outcomes",
      p.key_events === 0 ? "Check event tracking" : "Review conversion path",
      p.key_events +
        " key events across " +
        p.sessions +
        " GA4 sessions · " +
        p.event_density.toFixed(2) +
        " per 100 sessions, below " +
        p.target +
        " with ≥100 sessions",
      "Validate tracking before testing a clearer next step.",
      "Measure key events over a comparable period.",
      "Events may repeat. This measures event density, not a conversion probability.",
    );
  if (
    p.rate_conflict ||
    (p.ga4_present &&
      (!p.scope_verified || p.sessions == null || p.key_events == null)) ||
    sources.some((k) => !p[k + "_present"] || p[k + "_conflict"]) ||
    ["different", "unresolved"].includes(p.canonical_state) ||
    p.ctr_conflict ||
    p.position_state !== "observed" ||
    Object.keys(p).some((k) => k.endsWith("_state") && p[k] === "invalid") ||
    p.clicks == null ||
    p.impressions == null
  )
    push(
      "Evidence",
      "Resolve evidence gaps",
      [
        p.rate_conflict ? "Conflicting engagement rates" : "",
        p.ga4_present && !p.scope_verified
          ? "Confirm GA4 scope and definitions"
          : "",
        p.ga4_present && (p.sessions == null || p.key_events == null)
          ? "Missing GA4 sessions or key events"
          : "",
        p.ctr_conflict ? "CTR conflict" : "",
        p.clicks == null ? "Missing clicks" : "",
        p.impressions == null ? "Missing impressions" : "",
        ["different", "unresolved"].includes(p.canonical_state)
          ? "Canonical " + p.canonical_state
          : "",
        p.position_state !== "observed" ? "Position " + p.position_state : "",
        ...Object.keys(p).filter(
          (k) => k.endsWith("_state") && p[k] === "invalid",
        ),
        ...sources
          .filter((k) => !p[k + "_present"] || p[k + "_conflict"])
          .map(
            (k) => labels[k] + (p[k + "_conflict"] ? " conflict" : " missing"),
          ),
      ]
        .filter(Boolean)
        .join(", ") || p.score_reason,
      "Review missing or disputed records, identity, definitions and metric ranges before combining evidence.",
      "Reimport and check coverage.",
      "A missing value cannot establish inactivity.",
    );
  return result;
}
export function project(
  inputs: Inputs,
  cfg: Settings,
  daily: Page[] = [],
  progress = (msg: string) => {},
) {
  progress("Matching URLs and validating source records");
  const { pages, ledger, ranked } = reconcile(inputs, cfg, !!daily.length);
  progress("Checking metric definitions and evidence");
  const context = scope(cfg, inputs.ga4.header[inputs.ga4.map.url]);
  const rateIssues = new Set<string>();
  const plan: Page[] = [];
  const missing: Record<Source, string[]> = {
    screaming_frog: ["status_code"],
    gsc: ["clicks", "impressions", "position"],
    ga4: ["sessions", "engaged_sessions"],
  };
  const absent = sources.map((src) =>
    missing[src].filter((k) => inputs[src].map[k] == null),
  );
  for (const e of ledger) {
    if (e.disposition === "rejected" || e.disposition === "held") continue;
    const { rows, map } = inputs[e.source],
      r = rows[e.record - 1];
    const warnings: string[] = [];
    const read = (k: string) => r[map[k]] ?? "";
    const value = (k: string) => metric({ [k]: read(k) }, k)[0];
    const keys =
      e.source === "screaming_frog"
        ? ["status_code", "inlinks", "click_depth", "word_count"]
        : schema.fields[e.source];
    for (const k of keys) {
      if (map[k] == null) continue;
      const raw = read(k);
      if (!raw.trim()) {
        warnings.push(k + " missing");
        continue;
      }
      const [, state] = metric({ [k]: raw }, k);
      if (state === "invalid") warnings.push(k + " invalid");
    }
    if (e.source === "gsc") {
      const clicks = value("clicks"),
        impressions = value("impressions");
      if (clicks !== null && impressions !== null && clicks > impressions)
        warnings.push("clicks exceed impressions");
      if (
        read("ctr") &&
        impressions !== null &&
        impressions > 0 &&
        clicks !== null
      ) {
        const [ctr] = metric({ ctr: read("ctr") }, "ctr");
        if (
          ctr !== null &&
          Math.abs(ctr - clicks / impressions) > 0.000100000001
        )
          warnings.push("CTR conflicts with counts");
      }
    }
    if (e.source === "ga4") {
      const engaged = value("engaged_sessions"),
        sessions = value("sessions");
      if (engaged !== null && sessions !== null && engaged > sessions)
        warnings.push("engaged sessions exceed sessions");
    }
    if (e.canonical_state && e.canonical_state !== "same")
      warnings.push("canonical " + e.canonical_state);
    if (warnings.length) e.quality = warnings.join(" · ");
  }

  progress("Calculating business measures and ranking actions");
  const bi = {
    sessions: 0,
    engaged: 0,
    base: 0,
    revenue: 0,
    revenueN: 0,
    events: 0,
    eventBase: 0,
    weak: 0,
    eligible: 0,
    conflicts: 0,
    sessionN: 0,
  };
  pages.forEach((p, id) => {
    const b = business(p, context.verified);
    p.scope_verified = context.verified;
    p.rate_conflict = b.conflict;
    p.valid_engagement = b.engagement;
    p.event_density = b.rate;
    p.target = cfg.target ?? 3;
    if (b.conflict) {
      bi.conflicts++;
      rateIssues.add(p.url);
    }
    if (b.rate != null && p.sessions >= 100) bi.eligible++;
    if (b.rate != null && p.sessions >= 100 && b.rate < p.target) bi.weak++;
    if (context.verified && context.dim === "Landing page") {
      if (p.sessions != null) {
        bi.sessions += p.sessions;
        bi.sessionN++;
      }
      if (b.engagement != null) {
        bi.engaged += p.engaged_sessions;
        bi.base += p.sessions;
      }
      if (b.rate != null) {
        bi.events += p.key_events;
        bi.eventBase += p.sessions;
      }
      if (p.revenue != null && cfg.aggregation.currency) {
        bi.revenue += p.revenue;
        bi.revenueN++;
      }
    }

    p.id = id;
    const items = actions(p);
    p.kinds = items.map((a) => a.kind);
    items.forEach((a) =>
      plan.push({
        id,
        ...a,
        points: factors(p, a, cfg).points,
        priority_rank: 0,
      }),
    );
  });
  const gain = (a: Page) => (a.kind === "CTR" ? pages[a.id].missed_clicks : 0);
  plan.sort((a, b) => b.points - a.points || gain(b) - gain(a) || a.id - b.id);
  plan.forEach((a, i) => (a.priority_rank = i + 1));
  const counts = sources.map(
    (k) => pages.filter((p) => p[k + "_present"] && !p[k + "_conflict"]).length,
  );
  if (rateIssues.size)
    for (const e of ledger)
      if (e.source === "ga4" && rateIssues.has(e.url))
        e.quality = [e.quality, "Check reported engagement rate"]
          .filter(Boolean)
          .join(" · ");
  const overview = totals(pages);
  if (!context.verified || context.dim !== "Landing page") {
    overview.sessions = null;
    overview.sessions_count = 0;
  }
  const summary = {
    context,
    bi,
    absent,
    quality: ledger.filter((e) => e.quality).length,
    demo: !!daily.length,
    daily,
    totals: overview,
    counts,
    total: pages.length,
    matched: pages.filter((p) =>
      sources.every((k) => p[k + "_present"] && !p[k + "_conflict"]),
    ).length,
    held: ledger.filter((e) => e.disposition === "held").length,
    rejected: ledger.filter((e) => e.disposition === "rejected").length,
    technical: new Set(
      plan.filter((a) => a.kind === "Technical").map((a) => a.id),
    ).size,
    records: ledger.length,
    opportunities: plan.length,
    ranked: ranked.length,
    estimated: add(ranked.map((p) => p.missed_clicks)),
    site: cfg.site.base_url || pages[0]?.url.split("/")[2],
    cfg,
    top: plan.slice(0, 5).map((a) => ({ ...pages[a.id], action: a })),
    leaders: pages
      .filter((p) => p.clicks != null)
      .sort((a, b) => b.clicks - a.clicks)
      .slice(0, 6),
    sources: sources.map((k) => ({
      src: k,
      count: inputs[k].rows.length,
      mapped: Object.fromEntries(
        Object.entries(inputs[k].map).map(([field, i]) => [
          field,
          inputs[k].header[i],
        ]),
      ),
    })),
  };
  return { pages, ledger, plan, summary };
}
export type Project = ReturnType<typeof project>;
export type Summary = Project["summary"];
export function safe(v: unknown) {
  return typeof v === "string" &&
    (/^\s*[=+\-@＝＋－＠]/.test(v) || /^[\t\r\n]/.test(v))
    ? "'" + v
    : v;
}
export function download(db: Project, kind: string, full: boolean) {
  const redact = (v: string) => (full ? v : v?.split("?")[0]?.split("#")[0]);
  if (kind === "executive") return executive(db, full);
  const columns =
    kind === "pages"
      ? [
          ...schema.page,
          "channel",
          "dimension",
          "scope_verified",
          "rate_conflict",
          "event_density",
          "valid_engagement",
        ]
      : kind === "validation"
        ? [...schema.record, "quality", "missing_columns"]
        : [
            "priority_rank",
            "decision_version",
            "period_alignment",
            "points",
            "explanation",
            "channel",
            "dimension",
            "scope_verified",
            "event_density",
            "valid_engagement",
            "currency",
            "revenue",
            "url",
            "kind",
            "title",
            "evidence",
            "why",
            "measure",
            "limit",
            "estimated_incremental_clicks",
            "business_relevance",
            "confidence",
            "click_priority_score",
            "score_reason",
            "gsc_period",
            "ga4_period",
          ];
  const list: Page[] =
    kind === "pages" ? db.pages : kind === "validation" ? db.ledger : db.plan;
  const chunks: Blob[] = [];
  const lines = [["schema_version", "demo", ...columns].join(",")];
  const cell = (v: unknown) =>
    '"' + String(safe(v) ?? "").replaceAll('"', '""') + '"';
  for (const item of list) {
    if (lines.length === 512) {
      chunks.push(new Blob([lines.join("\r\n") + "\r\n"]));
      lines.length = 0;
    }
    const p = kind === "actions" ? { ...db.pages[item.id], ...item } : item;
    if (kind === "actions") {
      p.explanation = factors(p, item, db.summary.cfg).explanation;
      p.channel = db.summary.context.channel;
      p.dimension = db.summary.context.dim;
      p.click_priority_score = item.kind === "CTR" ? p.priority_score : null;
    }
    lines.push(
      [
        schema.version,
        db.summary.demo,
        ...columns.map((k) => {
          if (k === "decision_version") return "1.0";
          if (
            kind === "actions" &&
            item.kind !== "Outcomes" &&
            [
              "revenue",
              "event_density",
              "valid_engagement",
              "currency",
            ].includes(k)
          )
            return null;
          if (k === "channel") return db.summary.context.channel;
          if (k === "dimension") return db.summary.context.dim;
          if (k === "missing_columns")
            return db.summary.absent[sources.indexOf(item.source)].join(" | ");
          if (
            kind === "actions" &&
            item.kind !== "CTR" &&
            ["estimated_incremental_clicks", "priority_score"].includes(k)
          )
            return null;
          if (["url", "canonical", "raw_url"].includes(k)) return redact(p[k]);
          if (kind === "actions" && item.kind !== "CTR" && k === "confidence")
            return "review required";
          return p[k];
        }),
      ]
        .map(cell)
        .join(","),
    );
  }
  return new Blob(["\uFEFF", ...chunks, lines.join("\r\n")], {
    type: "text/csv;charset=utf-8",
  });
}
function executive(db: Project, full: boolean) {
  const s = db.summary,
    b = s.bi,
    t = s.totals;
  const lines: string[] = [];
  const escape = (x: unknown) =>
    String(x ?? "Unavailable")
      .replaceAll("&", "&amp;")
      .replaceAll("<", "&lt;")
      .replaceAll(">", "&gt;");
  const add = (tag: string, x: unknown) =>
    lines.push("<" + tag + ">" + escape(x) + "</" + tag + ">");
  const n = (v: number | null) =>
    v == null
      ? "unavailable"
      : v.toLocaleString("en-US", { maximumFractionDigits: 2 });
  add(
    "small",
    "STRATEGIC AI LEADER   /   SEARCH VISIBILITY     ·     " +
      (s.demo ? "FICTIONAL DEMO" : "LOCAL ANALYSIS"),
  );
  add("h1", "Executive review");
  add(
    "p",
    "Search Console · " +
      (s.cfg.periods.gsc || "unknown period") +
      "     |     GA4 · " +
      (s.cfg.periods.ga4 || "unknown period"),
  );
  add("h2", "Organic search");
  add(
    "strong",
    n(t.clicks) +
      " clicks   /   " +
      n(t.impressions) +
      " impressions   /   " +
      (t.ctr == null ? "CTR unavailable" : n(100 * t.ctr) + "% CTR"),
  );
  add(
    "p",
    "Clicks available on " +
      t.clicks_count +
      " pages and impressions on " +
      t.impressions_count +
      ". CTR uses paired counts on " +
      t.ctr_count +
      " pages.",
  );
  add(
    "p",
    s.matched +
      " of " +
      s.total +
      " pages matched across all sources. Usable crawl, GSC and GA4 keys respectively · " +
      s.counts.join(", ") +
      ". " +
      s.held +
      " held records, " +
      s.rejected +
      " rejected, " +
      s.quality +
      " rows with warnings. " +
      b.conflicts +
      " engagement rate conflicts.",
  );
  add("h2", "Business outcomes");
  add("p", s.context.note);
  add(
    "p",
    b.sessionN
      ? n(b.sessions) +
          " landing sessions across " +
          b.sessionN +
          " rows. " +
          (b.base
            ? n((b.engaged / b.base) * 100) +
              "% engagement across " +
              n(b.base) +
              " sessions. "
            : "Engagement unavailable. ") +
          (b.eventBase
            ? n(b.events) + " key events per " + n(b.eventBase) + " sessions. "
            : "Paired events unavailable. ") +
          (b.revenueN
            ? n(b.revenue) +
              " " +
              s.cfg.aggregation.currency +
              " revenue across " +
              b.revenueN +
              " pages."
            : "Revenue unavailable.")
      : "Landing totals withheld. Inspect individual GA4 records.",
  );
  add("h2", "Action priorities");
  add(
    "p",
    s.ranked
      ? n(s.estimated) +
          " modeled incremental clicks across " +
          s.ranked +
          " positive scenarios."
      : "No positive click scenarios available.",
  );
  add(
    "p",
    "The illustrative position curve uses a " +
      n(s.cfg.scoring.margin * 100) +
      " percentage point buffer. Query mix can change CTR. Priority points order actions and never forecast revenue. Unknown age and effort apply no discount.",
  );
  if (!s.top.length)
    add(
      "p",
      "No action met a rule. Review source coverage before interpreting this result.",
    );
  for (const p of s.top as Page[]) {
    const a = p.action;
    lines.push("<section>");
    add(
      "h3",
      a.priority_rank + ". " + a.title + " · " + n(a.points) + " points",
    );
    add("strong", full ? p.url : p.url.split(/[?#]/)[0]);
    add(
      "p",
      a.evidence +
        ". " +
        a.why +
        " " +
        (a.kind === "CTR"
          ? n(p.missed_clicks) + " modeled clicks."
          : "No quantified lift."),
    );
    add("p", a.measure + " " + a.limit);
    add("small", factors(p, a, s.cfg).explanation);
    lines.push("</section>");
  }
  if (s.demo) {
    add("h2", "Fictional follow-up exercises");
    add(
      "p",
      "Separate teaching examples. These scenarios are independent of the imported metrics.",
    );
    for (const [label, name, example] of examples) {
      add("h3", label + " · " + name);
      add("p", example);
    }
  }
  return new Blob(
    [
      '<!doctype html><html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width"><meta http-equiv="Content-Security-Policy" content="default-src &apos;none&apos;;style-src &apos;unsafe-inline&apos;"><title>Executive review | SAL</title><style>body{max-width:800px;margin:auto;padding:5%;color:#13233a;font:16px/1.55 system-ui;overflow-wrap:anywhere}h1{border-top:6px solid #1fb6d9;padding-top:16px;font-size:2.3rem}h2{color:#076e87}section{break-inside:avoid;border-top:1px solid #d7e0ea;padding:10px 0}small{color:#475569}h2,h3{break-after:avoid}</style><main>',
      ...lines,
      "</main></html>",
    ],
    { type: "text/html;charset=utf-8" },
  );
}
