import { h, fmt, pct, btn, icon, option, type Icon } from "./components.ts";
import {
  platforms,
  fields,
  statuses,
  type Kind,
  type analyzeGeo,
} from "./geo.ts";
import type { Page } from "./engine.ts";
export type Report = ReturnType<typeof analyzeGeo> & {
  demo: boolean;
  independent: boolean;
  counts: Record<Kind, number>;
};
export const sections = [
  "Observatory",
  "Discoverability",
  "Referrals",
  "Opportunities",
  "Evidence",
];
const ratio = (n: number, d: number) => (d ? pct(n / d) : "N/A");
const pair = (n: number, d: number) => fmt(n) + " / " + fmt(d);
const money = (r: Page) =>
  r.revenue == null ? "N/A" : fmt(r.revenue, 2) + " " + h(r.currency);
const table = (name: string, headers: string[], rows: string[][]) =>
  `<section class="panel geoTable"><h2>${name}</h2>${rows.length ? `<div class="scroll" tabindex="0" role="region" aria-label="${name}"><table><thead><tr>${headers.map((x) => "<th scope=col>" + x + "</th>").join("")}</tr></thead><tbody>${rows.map((r) => "<tr>" + r.map((x) => "<td>" + x + "</td>").join("") + "</tr>").join("")}</tbody></table></div>` : "<p>No matching evidence in this window.</p>"}</section>`;
const tiles = (rows: [string, Icon, string, string][]) =>
  `<div class="cards business">${rows.map(([label, i, v, detail]) => `<section class="panel metric"><h2>${icon(i, 17)} ${label}</h2><strong>${v}</strong><small>${detail}</small></section>`).join("")}</div>`;
const dateLabel = (x: string) => x?.replace("/", " to ") || "No period";
function periodSelect(
  name: string,
  id: string,
  values: string[],
  selected: string,
) {
  return values.length
    ? `<label>${name}<select id="${id}">${values.map((w) => option(w, dateLabel(w), selected)).join("")}</select></label>`
    : "";
}
const conditions = (g: Report) =>
  `<details class="geoNote"><summary>Test conditions · ${g.conditions.length} distinct</summary>${g.conditions.map((v) => "<p>" + h(v) + "</p>").join("")}<p>Count the exact normalized target once per completed response. Host citations include other paths on the same hostname. Keep original source exports for raw URLs. Brand rates exclude unknown mentions. Prompt coverage uses distinct prompt text. A competitor counts when the reviewer marked a visible citation. Frequency cannot establish market share, accuracy or retrieval.</p></details>`;
function observatory(g: Report) {
  const m = g.stats,
    p = g.prior;
  const bars = g.platforms
    .map(
      (x) =>
        `<div class="geoBar"><span>${h(x.name)}</span><div class="track"><i style="width:${x.n ? (100 * x.hits) / x.n : 0}%"></i></div><b>${pair(x.hits, x.n)}</b><span>${x.n ? fmt((100 * x.hits) / x.n, 1) + "%" : "N/A"}</span></div>`,
    )
    .join("");
  const diff = (n: number, d: number, a: number, b: number) =>
    d && b ? fmt(100 * (n / d - a / b), 2) + " pp" : "N/A";
  const change = (name: string, n: number, d: number, a: number, b: number) => [
    name,
    pair(a, b),
    pair(n, d),
    diff(n, d, a, b),
  ];
  return (
    tiles([
      [
        "Exact URL citations",
        "Link2",
        ratio(m.hits, m.n),
        pair(m.hits, m.n) + " completed answers",
      ],
      [
        "Brand mentions",
        "Flag",
        ratio(m.mentions, m.known),
        pair(m.mentions, m.known) + " known results",
      ],
      [
        "Prompt coverage",
        "Table2",
        ratio(m.covered, m.prompts),
        pair(m.covered, m.prompts) + " distinct prompts",
      ],
      [
        "Competitor citations",
        "Files",
        ratio(m.rivals, m.n),
        pair(m.rivals, m.n) + " completed answers",
      ],
    ]) +
    `<div class="geoSplit"><section class="panel options"><h2>Citation frequency by platform</h2><p>Responses citing the exact target URL / completed responses</p>${bars || "No observations yet."}</section><section class="panel options"><h2>Response coverage</h2><p>${m.n} of ${m.total} planned records completed</p><div class="geoRing" style="--share:${m.total ? (100 * m.n) / m.total : 0}%"><strong>${m.total ? fmt((100 * m.n) / m.total, 1) + "%" : "N/A"}</strong></div>${statuses.map((k) => `<div class="geoLine"><span>${k === "completed" ? "Completed" : k.charAt(0).toUpperCase() + k.slice(1)}</span><b>${g.statuses.find((x) => x.name === k)?.total ?? 0}</b></div>`).join("")}<p>${m.none} completed answers had no visible citations. ${m.domains} of ${m.n} cited the target host.</p></section></div>` +
    conditions(g) +
    (p
      ? table(
          "Comparable samples · change in percentage points",
          [
            "Measure",
            dateLabel(g.priorWindow),
            dateLabel(g.selected),
            "Change",
          ],
          [
            change("Exact URL", m.hits, m.n, p.hits, p.n),
            change("Target host", m.domains, m.n, p.domains, p.n),
            g.brandComparable
              ? change("Brand", m.mentions, m.known, p.mentions, p.known)
              : [
                  "Brand",
                  pair(p.mentions, p.known),
                  pair(m.mentions, m.known),
                  "Different known samples",
                ],
            change("Competitor", m.rivals, m.n, p.rivals, p.n),
          ],
        )
      : '<p class="geoNote">No comparable earlier sample. Match window lengths and completed tests by prompt, intent, target, platform, known model and conditions.</p>') +
    table(
      "Intent coverage",
      [
        "Intent",
        "Prompts covered",
        "Completed / planned",
        "Exact URL / completed",
      ],
      g.intents.map((c) => [
        h(c.name),
        pair(c.covered, c.prompts),
        pair(c.n, c.total),
        pair(c.hits, c.n),
      ]),
    ) +
    table(
      "Visible citation distribution",
      ["Cited URL", "Answers / completed"],
      g.distribution.map((x) => [h(x.name), pair(x.count, m.n)]),
    ) +
    table(
      "Competitor representation",
      ["Host", "Answers / completed"],
      g.rivals.map((x) => [h(x.name), pair(x.count, m.n)]),
    )
  );
}
function discover(g: Report, search: string, offset: number) {
  return (
    `<section class="panel options"><h2>Inspect available page evidence</h2><p>HTTP status describes the crawl response. It cannot confirm access for a specific AI crawler. Page checks come from a documented human review. Missing means no usable evidence. Unsupported means the review could not evaluate that criterion.</p><p>These checks cannot prove retrieval or citation. Agent execution and reliability remain untested.</p><div class="row"><label>Find a URL<input id="geoQuery" value="${h(search)}" type="search"></label>${btn("geoFind", "Search", "Search")}</div></section>` +
    table(
      "Page diagnostics · " + fmt(g.pageTotal) + " matching pages",
      [
        "Page",
        "Citation status",
        "Crawl",
        "Indexability",
        "Structured data",
        "Inlinks",
        "Page review",
      ],
      g.pageRows.map((r, i) => [
        h(r.url),
        h(r.state),
        h(r.diagnostics.crawl),
        h(r.diagnostics.indexability),
        h(r.diagnostics.structured_data),
        h(r.diagnostics.inlinks),
        btn("diagnose:" + i, "Inspect", "ArrowRight", "link"),
      ]),
    ) +
    `<div class="pager row">${offset ? btn("geoPrev", "Previous") : ""}<span>${g.pageTotal ? offset + 1 : 0} to ${Math.min(offset + 15, g.pageTotal)} of ${g.pageTotal}</span>${offset + 15 < g.pageTotal ? btn("geoNext", "Next") : ""}</div>`
  );
}
export function diagnostic(g: Report, i: number) {
  const r = g.pageRows[i];
  return `<p>${h(r.url)}</p><h3>${h(r.state)}</h3><p>${r.seen} citing responses across ${g.stats.n} completed answers. ${r.hits} of ${r.valid} completed tests targeting this page cited it. No completed test means the target rate is unavailable.</p><dl>${Object.entries(
    r.diagnostics,
  )
    .map(([k, v]) => `<dt>${h(k.replaceAll("_", " "))}</dt><dd>${h(v)}</dd>`)
    .join(
      "",
    )}</dl><p>Page review evidence · ${h(r.reference || "None provided")}</p><p>Readiness signals do not measure retrieval. No Agent Readiness Index total applies.</p>`;
}
function referrals(g: Report) {
  const r = g.observed,
    a = g.priorRef;
  const values = (x: Page) => [
    fmt(x.sessions),
    pct(x.engagement),
    fmt(x.events, 2),
    money(x),
  ];
  return (
    tiles([
      [
        "AI referral sessions",
        "ArrowRight",
        fmt(r.sessions),
        r.n + " qualifying rows",
      ],
      [
        "Engagement",
        "ChartLine",
        pct(r.engagement),
        fmt(r.sessions) + " referral sessions",
      ],
      ["Key events", "Flag", fmt(r.events, 2), "Only recorded referrals"],
      ["Revenue", "ChartNoAxesColumn", money(r), "Reported currency"],
    ]) +
    `<section class="panel options"><div class="row"><h2>Session source classification</h2>${btn("geoRules", "Edit rules", "SlidersHorizontal")}</div><p>Match an exact source hostname and the referral medium. Direct and unknown visits stay separate. These figures cannot measure total AI influence.</p><p>Scope · ${h(g.ref[0]?.scope || "Unavailable")}</p></section>` +
    (a
      ? table(
          "Comparable AI referrals",
          ["Window", "Sessions", "Engagement", "Key events", "Revenue"],
          [
            [dateLabel(g.refPrevious), ...values(a)],
            [dateLabel(g.range), ...values(r)],
          ],
        )
      : '<p class="geoNote">No comparable earlier referral window with matching duration, currency, scope and recorded AI visits.</p>') +
    table(
      "Traffic by session source",
      [
        "Source",
        "Medium",
        "Classification",
        "Sessions",
        "Engagement",
        "Key events",
        "Revenue",
      ],
      g.sources.map((x) => [
        h(x.source || "Missing"),
        h(x.medium),
        x.category,
        ...values(x),
      ]),
    ) +
    table(
      "AI referral landing pages",
      ["Landing URL", "Sessions", "Engagement", "Key events", "Revenue"],
      g.landings.map((x) => [h(x.url), ...values(x)]),
    )
  );
}
export function opportunities(g: Report) {
  return (
    `<section class="panel options"><h2>${g.findings.length} investigations</h2><p>Cross-channel comparisons require a matched URL and identical GSC and observation windows. The other checks use their own evidence. No causal effect, points or traffic lift assigned.</p><p>Observations · ${dateLabel(g.selected)} &nbsp; GA4 · ${dateLabel(g.range)}</p>${btn("opportunities", "Open SEO priorities", "Target", "link")} ${btn("geoFindings", "Export investigations with full URLs", "Download", "link")}</section>` +
    table(
      "SEO and AI evidence",
      [
        "Page or intent",
        "Observed evidence",
        "Decision rule",
        "Proposed action",
        "Limitation",
      ],
      g.findings.map((x) =>
        [x.subject, x.signal, x.rule, x.action, x.limit].map(h),
      ),
    )
  );
}

const descriptions: Record<Kind, string> = {
  observations:
    "One row per planned prompt or attempt. Completed answers require an evidence reference and brand status. Use | between URLs. Competitors must also appear among citations.",
  referrals:
    "Use disjoint GA4 session source, medium and landing rows. Declare identical filters and metric definitions in scope. Supply one currency throughout each window.",
  diagnostics:
    "One review per URL. Use pass, issue, unsupported or a blank for each criterion. Include the supporting reference.",
};
export function entry() {
  const labels: RowLabels = {
    start: "Period start",
    end: "Period end",
    target: "Target URL",
    conditions: "Conditions · language, location, mode",
    timestamp: "Timestamp with zone",
    evidence: "Evidence or answer reference",
    citations: "Visible citation URLs",
    competitors: "Competitor citation URLs",
    claim: "Claim or answer excerpt",
    brand: "Brand mentioned",
    intent: "Intent category",
    model: "Model if known",
  };
  return `<form id="geoForm"><p>${descriptions.observations} Leave response fields empty for all other statuses.</p><div class="formgrid">${fields.observations
    .map((k) => {
      const options =
        k === "status"
          ? statuses
          : k === "brand"
            ? ["", "yes", "no", "unknown"]
            : null;
      return `<label>${labels[k] || k[0].toUpperCase() + k.slice(1)}${options ? `<select name="${k}">${options.map((v) => option(v, v || "No result", "")).join("")}</select>` : `<input name="${k}" ${k === "platform" ? 'list="geoPlatforms" placeholder="Select or type another"' : ""} type="${["start", "end"].includes(k) ? "date" : "text"}" ${["platform", "start", "end", "target", "prompt", "conditions", "intent"].includes(k) ? "required" : ""} placeholder="${k === "timestamp" ? "2026-06-04T10:00:00Z" : ""}" maxlength="4000">`}</label>`;
    })
    .join(
      "",
    )}</div><datalist id="geoPlatforms">${platforms.map((x) => option(x, x, "")).join("")}</datalist><p role="alert" id="geoError"></p><button class="btn primary">Save observation</button></form>`;
}
type RowLabels = Record<string, string>;
function evidence(g: Report) {
  return (
    `<section class="panel options"><div class="row"><h2>Evidence workspace</h2>${g.demo ? btn("geoBlank", "Start blank AI workspace", "Files", "primary") : btn("geoEntry", "Add observation", "FileText", "primary")}</div>
 <p>${g.demo ? "Fictional records are read-only. Start blank to record your own evidence without mixing in demonstration data." : "CSV imports replace one AI table after validation. Manual entries append. A new SEO project or a reset clears AI records. Export first."} Files stay in this tab. Downloads include full URLs, prompts and evidence references. Exclude sensitive data.</p>
 <p>UTF-8 CSV · 2 MB and 5,000 records per table · Use separate non-overlapping date windows. ${g.duplicates} exact duplicate rows removed in the last update.</p></section><div class="three">${(Object.keys(fields) as Kind[]).map((k) => `<section class="panel options"><h2>${k.charAt(0).toUpperCase() + k.slice(1)} · ${g.counts[k]}</h2><p>${descriptions[k]}</p>${g.demo ? "" : `<label>Replace ${k}<input type="file" accept=".csv" data-geo="${k}"></label>`}<div class="row">${btn("geoTemplate:" + k, "Template", "Download", "link", "Template for " + k)}${btn("geoSave:" + k, "Export CSV", "Download", "link", "Export CSV for " + k)}</div></section>`).join("")}</div>` +
    table(
      "Observation ledger",
      ["Platform", "Prompt", "Intent", "Status", "Timestamp", "Reference"],
      g.active.map((r, i) => [
        h(r.platform),
        h(r.prompt),
        h(r.intent),
        h(r.status),
        h(r.timestamp || "Untested"),
        btn(
          "geoRecord:" + i,
          "View evidence",
          undefined,
          "link",
          "View evidence for " + r.platform + ", record " + (i + 1),
        ),
      ]),
    )
  );
}
export function renderGeo(
  g: Report,
  tab: number,
  offset: number,
  search: string,
  guide: boolean,
) {
  const help = [
    "Compare organic clicks in Overview with this sample of AI answers. Check the denominator and test conditions before interpreting a rate.",
    "Inspect the backpacking checklist. A reviewer flagged extractability. The missing citations cannot establish why a platform chose other sources.",
    "Read recorded GA4 referral sessions separately from all-channel landing outcomes. Inspect the source rules.",
    "Review aligned search and observation windows. Select a specific investigation and plan a repeat test.",
    "Inspect a response reference and export the fictional records. A real study needs its own prompts, responses and test conditions.",
  ];
  return `<div class="geo"><div class="heading"><div><h1 tabindex="-1">AI search intelligence</h1><div class="context">${g.demo ? "Fictional sample · No live platform results" : g.independent ? "Independent AI workspace · SEO demo excluded" : "Local evidence · No live platform requests"}</div></div><div class="actions">${btn("geoGuide", "Guide", "CirclePlay")}${btn("geoTab:4", "Manage evidence", "Upload", "primary")}</div></div>
 <div class="geoTabs">${sections.map((x, i) => `<button data-do="geoTab:${i}" ${i === tab ? 'aria-current="page"' : ""}>${x}</button>`).join("")}</div>
 ${guide ? `<div class="guide"><p>${tab + 1} / 5 · ${help[tab]}</p>${btn("geoAdvance", tab === 4 ? "Finish" : "Next", "ArrowRight")}</div>` : ""}
 <div class="row geoControls"><h2>${["Citation observatory", "Page diagnostics", "AI referral intelligence", "Unified investigations", "Evidence and imports"][tab]}</h2>${tab === 2 ? periodSelect("GA4 window", "refRange", g.refWindows, g.range) : periodSelect("Observation window", "geoRange", g.windows, g.selected)}</div>
 ${tab === 0 ? observatory(g) : tab === 1 ? discover(g, search, offset) : tab === 2 ? referrals(g) : tab === 3 ? opportunities(g) : evidence(g)}
 <p class="geoNote">Sampled answers vary by prompt, model, time and test conditions. Review the SAL <a rel="noreferrer" target="_blank" href="https://www.strategicaileader.com/ai-citation-audit/">AI Citation Audit</a> and <a rel="noreferrer" target="_blank" href="https://www.strategicaileader.com/agent-ready-website/">Agent Readiness Index</a>.</p></div>`;
}
