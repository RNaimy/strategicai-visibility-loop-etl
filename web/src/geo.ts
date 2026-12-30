import { normalize, metric, type Page, type Settings } from "./engine.ts";
import { parseCSV, safe } from "./project.ts";
export const platforms = [
  "Google AI Overviews",
  "Google AI Mode",
  "ChatGPT",
  "Perplexity",
  "Gemini",
  "Microsoft Copilot",
  "Claude",
  "Grok",
];
export const statuses = [
  "completed",
  "untested",
  "failed",
  "unavailable",
  "incomplete",
];
export const checks = [
  "entity",
  "organization",
  "extractability",
  "references",
  "freshness",
  "topical_context",
];
export const fields = {
  observations: [
    "start",
    "end",
    "platform",
    "model",
    "prompt",
    "intent",
    "target",
    "conditions",
    "status",
    "timestamp",
    "brand",
    "citations",
    "competitors",
    "evidence",
    "claim",
  ],
  referrals: [
    "start",
    "end",
    "scope",
    "source",
    "medium",
    "landing",
    "sessions",
    "engaged_sessions",
    "key_events",
    "revenue",
    "currency",
  ],
  diagnostics: ["url", ...checks, "evidence"],
};
export type Kind = keyof typeof fields;
export type Row = Record<string, string>;
export const defaults = [
  "chatgpt.com",
  "chat.openai.com",
  "perplexity.ai",
  "www.perplexity.ai",
  "gemini.google.com",
  "copilot.microsoft.com",
  "claude.ai",
  "grok.com",
];
export function empty() {
  return {
    observations: [] as Row[],
    referrals: [] as Row[],
    diagnostics: [] as Row[],
    rules: [...defaults],
    duplicates: 0,
  };
}
export type Store = ReturnType<typeof empty>;
const key = (...v: unknown[]) => JSON.stringify(v);
export const period = (r: Row) => r.start + "/" + r.end;
const split = (s: string) => (s ? s.split("|").map((x) => x.trim()) : []);
const unique = <T>(v: T[]) => [...new Set(v)];
function requireValue(ok: unknown, detail: string): asserts ok {
  if (!ok) throw Error(detail);
}
function date(s: string) {
  requireValue(
    /^\d{4}-\d\d-\d\d$/.test(s) &&
      Number.isFinite(Date.parse(s)) &&
      new Date(s).toISOString().slice(0, 10) === s,
    "Use real dates in YYYY-MM-DD format.",
  );
  return Date.parse(s);
}
function identity(r: Row) {
  return key(
    r.platform.toLowerCase(),
    r.model,
    r.prompt,
    r.intent,
    r.conditions,
    r.target,
  );
}
export function rules(input: string) {
  const a = unique(
    input
      .toLowerCase()
      .split(/[,\s]+/)
      .filter(Boolean),
  );
  requireValue(
    a.length <= 100 && a.every((s) => /^(?:[a-z0-9-]+\.)+[a-z]{2,}$/.test(s)),
    "Enter exact hostnames separated by commas, without wildcards or paths.",
  );
  return a;
}
export function classify(r: Row, hosts: string[]) {
  const source = r.source.toLowerCase(),
    medium = r.medium.toLowerCase();
  if (["(direct)", "direct"].includes(source)) return "Direct";
  if (
    ["", "(not set)", "(unknown)", "unknown", "unassigned", "(none)"].includes(
      source,
    )
  )
    return "Unknown";
  return medium === "referral" && hosts.includes(source)
    ? "AI referral"
    : "Other";
}
export function readRows(kind: Kind, text: string) {
  const rows = parseCSV(text),
    headers = rows.shift()?.map((v) => v.trim().toLowerCase()) ?? [];
  requireValue(
    rows.length &&
      headers.length === fields[kind].length &&
      new Set(headers).size === headers.length &&
      fields[kind].every((k) => headers.includes(k)),
    "Use the " + kind + " template with all headers and at least one row.",
  );
  return rows.map((cells, i) => {
    requireValue(
      cells.length === headers.length,
      "Record " + (i + 1) + " has the wrong column count.",
    );
    return Object.fromEntries(headers.map((k, j) => [k, cells[j]])) as Row;
  });
}
export function validate(kind: Kind, rows: Row[], site: Settings["site"]) {
  requireValue(rows.length <= 5000, "Use up to 5,000 records per AI table.");
  const records = new Map<string, Row>(),
    configs = new Set<string>();
  const url = (v: string) => {
    const u = normalize(v, site);
    requireValue(
      u,
      "Use a valid HTTP(S) URL without credentials or sensitive parameters.",
    );
    return u;
  };
  for (const [i, raw] of rows.entries()) {
    try {
      const r = Object.fromEntries(
        fields[kind].map((k) => [k, (raw[k] ?? "").trim()]),
      ) as Row;
      requireValue(
        Object.values(r).every((s) => s.length <= 4000),
        "Limit each field to 4,000 characters.",
      );
      let id: string;
      if (kind === "diagnostics") {
        r.url = url(r.url);
        id = r.url;
        requireValue(
          r.evidence,
          "Provide a source reference for the page checks.",
        );
        for (const k of checks)
          requireValue(
            ["", "pass", "issue", "unsupported"].includes(r[k]),
            "Use pass, issue, unsupported or blank for " + k + ".",
          );
      } else {
        requireValue(
          date(r.start) <= date(r.end),
          "Check the reporting window.",
        );

        if (kind === "observations") {
          requireValue(
            r.platform &&
              r.prompt &&
              r.intent &&
              r.conditions &&
              statuses.includes(r.status),
            "Platform, prompt, intent, conditions and valid status are required.",
          );
          r.platform =
            platforms.find(
              (x) => x.toLowerCase() === r.platform.toLowerCase(),
            ) ?? r.platform;
          r.target = url(r.target);
          if (r.status === "untested")
            requireValue(
              !r.timestamp,
              "Untested records cannot have a response time.",
            );
          else {
            requireValue(
              /^\d{4}-\d\d-\d\dT\d\d:\d\d(:\d\d(\.\d{1,3})?)?(Z|[+-]\d\d:\d\d)$/.test(
                r.timestamp,
              ) && Number.isFinite(Date.parse(r.timestamp)),
              "Use an ISO timestamp with timezone.",
            );
            date(r.timestamp.slice(0, 10));
            requireValue(
              +r.timestamp.slice(11, 13) < 24,
              "Use hours 00 to 23.",
            );
            r.timestamp = new Date(r.timestamp).toISOString();
            requireValue(
              r.timestamp.slice(0, 10) >= r.start &&
                r.timestamp.slice(0, 10) <= r.end,
              "UTC observation time falls outside the window.",
            );
          }
          if (r.status === "completed") {
            requireValue(
              ["yes", "no", "unknown"].includes(r.brand) && r.evidence,
              "Completed answers need a brand status and evidence reference.",
            );
            requireValue(
              split(r.citations).length <= 50,
              "Use up to 50 citation URLs per answer.",
            );
            const refs = unique(split(r.citations).map(url)),
              rivals = unique(split(r.competitors).map(url));
            requireValue(
              rivals.every(
                (u) =>
                  refs.includes(u) &&
                  new URL(u).hostname !== new URL(r.target).hostname,
              ),
              "Competitors must be visible citations outside the target host.",
            );
            r.citations = refs.join("|");
            r.competitors = rivals.join("|");
          } else
            requireValue(
              !r.brand && !r.citations && !r.competitors && !r.claim,
              "Leave result fields blank unless completed.",
            );
          id = key(
            r.platform.toLowerCase(),
            r.model,
            r.prompt,
            r.conditions,
            r.timestamp,
            r.timestamp ? "" : period(r),
          );
        } else {
          requireValue(
            r.scope && r.medium,
            "Provide a consistent GA4 scope and session medium.",
          );
          r.landing = url(r.landing);
          r.source = r.source.toLowerCase();
          r.medium = r.medium.toLowerCase();
          requireValue(
            !r.source.includes("/") && !r.source.includes("@"),
            "Use a session source name or exact host.",
          );
          for (const k of [
            "sessions",
            "engaged_sessions",
            "key_events",
            "revenue",
          ]) {
            const [v, state] = metric(r, k);
            requireValue(
              state !== "invalid" && (k !== "sessions" || v != null),
              "Check " + k + ".",
            );
            r[k] = v == null ? "" : String(v);
          }
          requireValue(
            +r.engaged_sessions <= +r.sessions,
            "Engaged sessions exceed sessions.",
          );
          requireValue(
            (!r.currency && !r.revenue) || /^[A-Z]{3}$/.test(r.currency),
            "Use a three-letter uppercase currency for revenue.",
          );
          configs.add(key(period(r), r.scope, r.currency));
          id = key(period(r), r.source, r.medium, r.landing);
        }
      }
      const prev = records.get(id);
      requireValue(
        !prev || key(prev) === key(r),
        "Conflicting duplicate. Reconcile the source rows.",
      );
      records.set(id, r);
    } catch (e) {
      throw Error("Record " + (i + 1) + ". " + (e as Error).message);
    }
  }
  const periods = unique(
    [...records.values()].filter(() => kind !== "diagnostics").map(period),
  ).sort();
  requireValue(
    periods.length <= 24 &&
      periods.every((w, i) => !i || periods[i - 1].slice(11) < w.slice(0, 10)),
    "Use up to 24 distinct, non-overlapping windows per table.",
  );
  requireValue(
    configs.size <= periods.length,
    "Use one scope and currency per referral window, including rows without revenue.",
  );
  return {
    rows: [...records.values()],
    duplicates: rows.length - records.size,
  };
}
export function csv(kind: Kind, rows: Row[]) {
  const cell = (x: string) => '"' + String(safe(x)).replaceAll('"', '""') + '"';
  return [
    fields[kind].join(","),
    ...rows.map((r) => fields[kind].map((k) => cell(r[k] ?? "")).join(",")),
  ].join("\r\n");
}
const completed = (r: Row) => r.status === "completed";
const hit = (r: Row) => split(r.citations).includes(r.target);
const group = (rows: Row[], by: (r: Row) => string) => {
  const map = new Map<string, Row[]>();
  for (const r of rows) {
    const k = by(r);
    if (!map.has(k)) map.set(k, []);
    map.get(k)!.push(r);
  }
  return map;
};
export function stats(rows: Row[]) {
  const valid = rows.filter(completed);
  return {
    n: valid.length,
    total: rows.length,
    hits: valid.filter(hit).length,
    domains: valid.filter((r) =>
      split(r.citations).some(
        (u) => new URL(u).hostname === new URL(r.target).hostname,
      ),
    ).length,
    mentions: valid.filter((r) => r.brand === "yes").length,
    known: valid.filter((r) => r.brand !== "unknown").length,
    rivals: valid.filter((r) => r.competitors).length,
    covered: unique(valid.map((r) => r.prompt)).length,
    prompts: unique(rows.map((r) => r.prompt)).length,
    none: valid.filter((r) => !r.citations).length,
  };
}
export function rollup(rows: Row[]) {
  const total = (k: string) =>
    rows.length && rows.every((r) => r[k] != null && r[k] !== "")
      ? rows.reduce((n, r) => n + Number(r[k]), 0)
      : null;
  const sessions = total("sessions"),
    engaged = total("engaged_sessions");
  return {
    sessions,
    engagement: sessions && engaged != null ? engaged / sessions : null,
    events: total("key_events"),
    revenue: total("revenue"),
    currency: rows[0]?.currency ?? "",
    n: rows.length,
  };
}
const span = (r: Row) => date(r.end) - date(r.start);
export function comparable(a: Row[], b: Row[], ref = false) {
  if (
    !a.length ||
    !b.length ||
    span(a[0]) !== span(b[0]) ||
    a[0].end >= b[0].start
  )
    return false;
  if (ref) return a[0].scope === b[0].scope && a[0].currency === b[0].currency;
  const cohort = (v: Row[]) => key(v.filter(completed).map(identity).sort());
  return (
    a.some(completed) &&
    [...a, ...b]
      .filter(completed)
      .every(
        (r) => r.model && !/^(unknown|unspecified|n\/a)$/i.test(r.model),
      ) &&
    cohort(a) === cohort(b)
  );
}
export function sample(site: Settings["site"]) {
  const store = empty(),
    base = "https://summittrail.example";
  const paths = [
    "/shop/lightweight-hiking-boots",
    "/guides/backpacking-checklist",
    "/shop/waterproof-jackets",
    "/shop/daypacks",
    "/guides/trail-running-shoes",
    "/shop/tent-buying-guide",
    "/shop/sleeping-bags",
    "/guides/camp-kitchens",
  ];
  const prompts = [
    "Which lightweight hiking boots suit wet trails?",
    "What should go in a weekend pack?",
    "Compare waterproof shells for warm weather.",
    "How do I fit a daypack?",
    "How much grip do trail shoes need?",
    "Compare two-person tents for windy camps.",
    "How should I store a sleeping bag?",
    "Where can I find a camp kitchen checklist?",
  ];
  const windows = [
    ["2026-05-04", "2026-05-31"],
    ["2026-06-01", "2026-06-28"],
  ];
  for (const [w, [start, end]] of windows.entries()) {
    platforms.forEach((platform, i) => {
      for (let j = 0; j < 4; j++) {
        const t = (i + j) % 8,
          k = i * 4 + j,
          target = base + paths[t],
          status =
            t === 7
              ? "untested"
              : k === 6
                ? "failed"
                : k === 12
                  ? "unavailable"
                  : k === 21
                    ? "incomplete"
                    : "completed",
          done = status === "completed";
        const cited = done && t !== 1 && (t === 5 || (k * 7 + w * 2) % 10 < 4);
        const competitors =
          done && k % 3 === 0 ? "https://ridge.example/field-guide" : "";
        store.observations.push({
          start,
          end,
          platform,
          model: "Simulation A",
          prompt: prompts[t],
          intent: [
            "Commercial",
            "Planning",
            "Comparison",
            "How-to",
            "Research",
            "Comparison",
            "How-to",
            "Local",
          ][t],
          target,
          conditions: "US · English · desktop · fresh session · search on",
          status,
          timestamp:
            status === "untested"
              ? ""
              : start +
                "T" +
                String(10 + i).padStart(2, "0") +
                ":0" +
                j +
                ":00Z",
          brand: done
            ? k === 1
              ? "unknown"
              : cited || k % 3 === 1
                ? "yes"
                : "no"
            : "",
          citations: [cited ? target : "", competitors]
            .filter(Boolean)
            .join("|"),
          competitors,
          evidence:
            status === "untested"
              ? ""
              : "Fictional exercise " + (w + 1) + "." + k,
          claim: done
            ? "Simulated equipment guidance. No real platform response."
            : "",
        });
      }
    });
    [
      "chatgpt.com",
      "perplexity.ai",
      "gemini.google.com",
      "copilot.microsoft.com",
      "claude.ai",
      "grok.com",
      "(direct)",
      "(not set)",
      "news.example",
    ].forEach((source, i) => {
      const sessions = 150 - i * 14 + w * (17 - i),
        events = i === 1 ? 0 : Math.round(sessions * 0.04);
      store.referrals.push({
        source,
        medium: i === 6 ? "(none)" : "referral",
        landing: base + paths[i % 8],
        sessions: String(sessions),
        engaged_sessions: String(
          Math.round(sessions * (i === 1 ? 0.31 : 0.63)),
        ),
        key_events: String(events),
        revenue: String(events * 42),
        currency: "USD",
        start,
        end,
        scope: "Fictional store · landing page · session source · purchases",
      });
    });
  }
  store.diagnostics = paths.map((u, i) => ({
    url: base + u,
    entity: i === 3 ? "issue" : "pass",
    organization: i === 2 ? "issue" : "pass",
    extractability: i === 1 ? "issue" : "pass",
    references: i === 5 ? "issue" : "",
    freshness: i === 3 ? "issue" : "unsupported",
    topical_context: i === 6 ? "issue" : "pass",
    evidence: "Fictional page inspection " + (i + 1),
  }));
  for (const k of Object.keys(fields) as Kind[])
    store[k] = validate(k, store[k], site).rows;
  return store;
}
export function inspect(p: Page, r?: Row) {
  const crawl = p.screaming_frog_conflict
    ? "conflicting"
    : p.status_code != null
      ? "HTTP " + p.status_code
      : "missing";
  const result: Row = {
    crawl,
    indexability: p.indexability || "missing",
    structured_data: p.schema_status || "missing",
    inlinks: p.inlinks == null ? "missing" : String(p.inlinks),
  };
  for (const c of checks) result[c] = r?.[c] || "missing";
  return result;
}
const remedies: Row = {
  entity: "Name the organization and clarify what it offers.",
  organization: "Group related material under descriptive headings.",
  extractability: "Present an explicit answer near the matching question.",
  references: "Attach relevant primary sources to factual claims.",
  freshness: "Recheck time-sensitive claims against current sources.",
  topical_context: "Review contextual links from related topic pages.",
};
export function analyzeGeo(
  store: Store,
  pages: Page[],
  window: string,
  refWindow: string,
  standalone = false,
  offset = 0,
  search = "",
) {
  const windows = unique(store.observations.map(period)).sort().reverse(),
    refWindows = unique(store.referrals.map(period)).sort().reverse();
  const selected = windows.includes(window) ? window : windows[0],
    range = refWindows.includes(refWindow) ? refWindow : refWindows[0];
  const active = store.observations.filter((r) => period(r) === selected),
    previous = store.observations.filter(
      (r) => period(r) === windows[windows.indexOf(selected) + 1],
    );
  const by = (col: string) =>
    Array.from(
      group(active, (r) => r[col]),
      ([name, rows]) => ({ name, ...stats(rows) }),
    );
  const valid = active.filter(completed),
    byTarget = group(active, (r) => r.target),
    distribution = new Map<string, number>(),
    rivals = new Map<string, number>();
  for (const row of valid) {
    for (const u of split(row.citations))
      distribution.set(u, (distribution.get(u) ?? 0) + 1);
    for (const host of unique(
      split(row.competitors).map((u) => new URL(u).hostname),
    ))
      rivals.set(host, (rivals.get(host) ?? 0) + 1);
  }
  const counts = (m: Map<string, number>) =>
    Array.from(m, ([name, count]) => ({ name, count })).sort(
      (a, b) => b.count - a.count,
    );
  const ref = store.referrals.filter((r) => period(r) === range),
    prior = store.referrals.filter(
      (r) => period(r) === refWindows[refWindows.indexOf(range) + 1],
    );
  const ai = (r: Row) => classify(r, store.rules) === "AI referral",
    observed = ref.filter(ai),
    priorAI = prior.filter(ai);
  const landings = Array.from(
    group(observed, (r) => r.landing),
    ([url, rows]) => ({ url, ...rollup(rows) }),
  );
  const sources = Array.from(
    group(ref, (r) => key(r.source, r.medium)),
    ([, rows]) => ({
      source: rows[0].source,
      medium: rows[0].medium,
      category: classify(rows[0], store.rules),
      ...rollup(rows),
    }),
  );
  const intents = by("intent"),
    findings: Page[] = [];
  const recommend = (
    subject: string,
    signal: string,
    rule: string,
    action: string,
    limit: string,
  ) => findings.push({ subject, signal, rule, action, limit });
  for (const c of intents)
    if (c.covered < c.prompts)
      recommend(
        c.name,
        c.covered + " of " + c.prompts + " prompts completed",
        "Below full prompt coverage",
        "Run the outstanding prompts with recorded conditions.",
        "A missing response says nothing about citation likelihood.",
      );
  for (const r of landings)
    if (
      r.sessions != null &&
      r.sessions >= 100 &&
      (r.events === 0 || (r.engagement != null && r.engagement < 0.5))
    )
      recommend(
        r.url,
        r.sessions +
          " AI referral sessions · " +
          (r.events === 0 ? "zero events" : "engagement below 50%"),
        "At least 100 sessions and zero events or low engagement",
        "Check event instrumentation, then review the landing experience.",
        "Only recorded referrals in " + range + ". No causal attribution.",
      );
  const notes = new Map(store.diagnostics.map((r) => [r.url, r]));
  const keys = new Set([
    ...notes.keys(),
    ...byTarget.keys(),
    ...distribution.keys(),
  ]);
  const matches = new Map<string, Page>();
  if (!standalone)
    for (const p of pages) if (keys.has(p.url)) matches.set(p.url, p);
  const evidence = Array.from(keys, (url) => {
    const p = matches.get(url) ?? { url },
      r = notes.get(url),
      diagnostics = inspect(p, r);
    const rows = byTarget.get(url) ?? [],
      m = stats(rows),
      seen = distribution.get(url) ?? 0;
    const state = seen
      ? "Cited"
      : m.n
        ? "Tested · no citation"
        : rows.some((x) => x.status !== "untested")
          ? "No valid answer"
          : "Untested";
    const aligned =
      selected &&
      p.gsc_period === selected &&
      !p.ctr_conflict &&
      p.ctr_state === "derived" &&
      !p.gsc_conflict &&
      !p.screaming_frog_conflict &&
      !["different", "unresolved"].includes(p.canonical_state);
    if (aligned && p.clicks >= 100 && m.n > 0 && !seen)
      recommend(
        url,
        p.clicks +
          " GSC clicks · 0 citations across " +
          m.n +
          " target answers",
        "At least 100 clicks and no observed URL citations",
        "Inspect visible sources for these prompts and repeat the sample.",
        "Limited prompts cannot establish absence from other answers.",
      );
    if (aligned && seen && p.impressions >= 1000 && p.ctr < 0.03)
      recommend(
        url,
        seen +
          " citing answers · " +
          p.impressions +
          " impressions · " +
          (100 * p.ctr).toFixed(2) +
          "% CTR",
        "Cited with at least 1,000 impressions and CTR below 3%",
        "Compare query intent and test a more specific title.",
        "The channels measure different behavior.",
      );
    for (const c of checks)
      if (r?.[c] === "issue")
        recommend(
          url,
          c.replaceAll("_", " ") + " · " + r.evidence,
          "Reviewer recorded an issue",
          remedies[c],
          "Recheck the original evidence. No citation effect is established.",
        );
    return {
      url,
      state,
      seen,
      valid: m.n,
      hits: m.hits,
      diagnostics,
      reference: r?.evidence,
      clicks: p.clicks,
      aligned: !!aligned,
    };
  });
  const remaining = standalone
    ? []
    : pages.filter(
        (p) =>
          !keys.has(p.url) &&
          p.url.toLowerCase().includes(search.toLowerCase()),
      );
  const filtered = evidence.filter((e) =>
    e.url.toLowerCase().includes(search.toLowerCase()),
  );
  const pageRows = [
    ...filtered.slice(offset, offset + 15),
    ...remaining
      .slice(
        Math.max(0, offset - filtered.length),
        Math.max(0, offset + 15 - filtered.length),
      )
      .map((p) => ({
        url: p.url,
        diagnostics: inspect(p),
        state: "Untested",
        seen: 0,
        valid: 0,
        hits: 0,
        clicks: p.clicks,
        reference: "",
        aligned: p.gsc_period === selected,
      })),
  ];
  return {
    pageRows,
    pageTotal: filtered.length + remaining.length,
    selected,
    range,
    windows,
    refWindows,
    stats: stats(active),
    statuses: by("status"),
    platforms: by("platform"),
    intents,
    distribution: counts(distribution),
    rivals: counts(rivals),
    conditions: unique(active.map((r) => r.conditions)),
    prior: comparable(previous, active) ? stats(previous) : null,
    brandComparable: comparable(
      previous.filter((r) => r.brand !== "unknown"),
      active.filter((r) => r.brand !== "unknown"),
    ),
    priorWindow: previous[0] && period(previous[0]),
    active,
    ref,
    observed: rollup(observed),
    landings,
    sources,
    priorRef:
      comparable(prior, ref, true) && priorAI.length && observed.length
        ? rollup(priorAI)
        : null,
    refPrevious: prior[0] && period(prior[0]),
    rules: store.rules,
    duplicates: store.duplicates,
    findings,
  };
}
