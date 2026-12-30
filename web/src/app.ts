import { limits } from "./limits.ts";
import {
  schema,
  sources,
  type Page,
  type Source,
  type Settings,
} from "./engine.ts";
import { factors, weights, labelsForWeights, examples } from "./decision.ts";
import { safe, labels, type Summary } from "./project.ts";
import {
  path,
  h,
  icon,
  btn,
  ib,
  option,
  cards,
  chart,
  coverage,
  tableView,
  defs,
  names,
  fmt,
  pct,
  val,
  dailyRows,
  srcIcon,
  type Icon,
} from "./components.ts";
declare const WORKER: string, LOGO: string, LICENSES: string;
const $ = <T extends HTMLElement = HTMLElement>(sel: string) =>
  document.querySelector<T>(sel)!;
const field = (name: string) => $<HTMLInputElement>("#" + name);
import { renderGeo, entry, diagnostic, type Report } from "./geoView.ts";
let geo: Report | undefined,
  geoTab = 0,
  geoOffset = 0,
  geoQuery = "",
  geoGuide = false;
function askGeo(options: Page = {}) {
  send("geo", {
    window: geo?.selected,
    range: geo?.range,
    offset: geoOffset,
    search: geoQuery,
    ...options,
  });
}
function showGeo() {
  if (view !== "geo" || !geo) return;
  main.innerHTML = renderGeo(geo, geoTab, geoOffset, geoQuery, geoGuide);
  document.title = "AI search intelligence | SAL";
}
const root = document.documentElement;
const nav: [string, string, Icon][] = [
  ["overview", "Overview", "LayoutDashboard"],
  ["opportunities", "Opportunities", "Target"],
  ["geo", "AI search", "Globe2"],
  ["business", "Business", "ChartNoAxesColumn"],
  ["pages", "Pages", "Files"],
  ["imports", "Import studio", "Upload"],
  ["exports", "Exports", "Download"],
];
let view = "overview",
  trend = "clicks",
  days = 28,
  s: Summary,
  worker: Worker,
  request = 0,
  tour = -1,
  offset = 0,
  query = "",
  filter = "",
  sort = "",
  pageId: number | null = null;
let drafts: Partial<Record<Source, Page>> = {},
  cfg: Settings = structuredClone(schema.defaults);

const modal = $<HTMLDialogElement>("#modal"),
  main = $("main");
const navItems = () =>
  nav
    .map(
      ([key, label, i]) =>
        '<button data-do="' +
        key +
        '" ' +
        (view === key ? 'aria-current="page"' : "") +
        ">" +
        icon(i) +
        label +
        "</button>",
    )
    .join("");
function shell() {
  $("header").innerHTML =
    '<div class="wrap top"><a href="https://www.strategicaileader.com/" target="_blank" rel="noreferrer" class="logo"><img src="' +
    LOGO +
    '" alt="SAL StrategicAILeader.com"></a><nav aria-label="Main">' +
    navItems() +
    '</nav><div class="tools">' +
    ib("method", "Methodology", "BookOpen") +
    ib(
      "theme",
      "Switch theme",
      root.dataset.theme === "dark" ? "Sun" : "Moon",
    ) +
    ib("menu", "Navigation", "Menu") +
    "</div></div>";
}
function dialog(title: string, body: string, kind = "") {
  modal.dataset.kind = kind;
  modal.innerHTML =
    '<div class="row cap"><h2 id="dialogTitle">' +
    h(title) +
    "</h2>" +
    ib("close", "Close", "X") +
    '</div><div class="inside">' +
    body +
    "</div>";
  if (!modal.open) modal.showModal();
  modal.scrollTop = 0;
  modal.querySelector("button")?.focus();
}
const dismiss = () => {
  modal.close();
};
function alertUser(msg: string) {
  $("#notice").textContent = msg;
  $("#notice").hidden = !msg;
  if (msg) $("#notice").scrollIntoView({ block: "nearest" });
}
const busy = (on: boolean) => {
  $("header").inert = on;
  main.inert = on;
  $("footer").inert = on;
  $("#busy").hidden = !on;
  main.setAttribute("aria-busy", String(on));
};
const constrained =
  matchMedia("(pointer: coarse)").matches ||
  ((navigator as Navigator & { deviceMemory?: number }).deviceMemory ?? 8) <= 4;
let pendingFocus: HTMLElement | null = null;
function send(type: string, data: Page = {}) {
  if (["geo", "preview", "apply", "demo", "export", "score"].includes(type)) {
    pendingFocus =
      document.activeElement instanceof HTMLElement
        ? document.activeElement
        : null;
    $("#stage").textContent =
      type === "export" ? "Preparing download" : "Processing locally…";
    busy(true);
    alertUser("");
  }
  worker.postMessage({
    ...data,
    constrained,
    type,
    request: type === "list" ? ++request : request,
  });
}
function start() {
  worker?.terminate();
  const url = URL.createObjectURL(
    new Blob([WORKER], { type: "text/javascript" }),
  );
  worker = new Worker(url);
  URL.revokeObjectURL(url);
  worker.onerror = () => {
    busy(false);
    alertUser("The processing worker stopped. Reload to restart.");
  };
  worker.onmessage = ({ data: r }) => {
    if (r.type === "progress") {
      $("#stage").textContent = r.message;
      return;
    }
    const returnTo = pendingFocus;
    if (["geo", "error", "summary", "preview", "download"].includes(r.type))
      pendingFocus = null;
    if (r.type === "geo") {
      busy(false);
      dismiss();
      geo = r.data;
      showGeo();
      if (view === "geo") {
        const id = returnTo?.id;
        const next =
          id === "geoRange" || id === "refRange"
            ? document.getElementById(id)
            : null;
        (next ?? $("h1")).focus({ preventScroll: true });
      }
      return;
    }
    if (r.type === "error") {
      if (modal.open && $("#geoError")) {
        busy(false);
        $("#geoError").textContent = r.message;
        return;
      }
      busy(false);
      if (r.src) {
        delete drafts[r.src as Source];
        if (view === "imports") refreshCard(r.src);
      }
      alertUser(r.message);
      return;
    }
    if (r.type === "summary") {
      busy(false);
      s = r.summary;
      geo = undefined;
      geoQuery = "";
      geoOffset = 0;
      if (r.operation === "apply") {
        geoTab = 0;
        geoGuide = false;
      }
      if (r.operation === "apply") {
        drafts = {};
        cfg = structuredClone(schema.defaults);
      }
      if (view === "imports" && r.operation === "apply") view = "overview";
      render();
      if (pageId != null) send("page", { id: pageId });
      else if (r.operation === "demo" && returnTo?.id === "range")
        field("range")?.focus({ preventScroll: true });
      else if (r.operation === "apply") $("h1").focus();
    } else if (r.type === "preview") {
      busy(false);
      drafts[r.src as Source] = r.preview;
      if (view === "imports") {
        refreshCard(r.src);
        $("#file-" + r.src)?.focus({ preventScroll: true });
      }
    } else if (r.type === "list" && r.request === request && $("#results")) {
      $("#results").innerHTML =
        tableView(r.items, view) +
        '<div class="pager row"><span>' +
        fmt(r.total ? offset + 1 : 0) +
        " to " +
        fmt(Math.min(r.total, offset + 12)) +
        " of " +
        fmt(r.total) +
        '</span><div><button class="ib" aria-label="Previous page" data-do="prev" ' +
        (!offset ? "disabled" : "") +
        ">" +
        icon("ChevronLeft") +
        '</button><button class="ib" aria-label="Next page" data-do="next" ' +
        (offset + 12 >= r.total ? "disabled" : "") +
        ">" +
        icon("ChevronRight") +
        "</button></div></div>";
    } else if (r.type === "page") {
      detail(r.page, r.records, r.findings);
    } else if (r.type === "download") {
      busy(false);
      if (returnTo?.isConnected) returnTo.focus({ preventScroll: true });
      const a = document.createElement("a");
      a.href = URL.createObjectURL(r.file);
      a.download =
        "sal-" +
        ((r.fiction ?? s.demo) ? "demo-" : "") +
        r.kind +
        (r.kind === "executive" ? ".html" : ".csv");
      a.click();
      setTimeout(() => URL.revokeObjectURL(a.href), 30000);
    }
  };
  send("demo", { days });
}
function heading(title: string, description: string, tools = "") {
  return (
    '<div class="heading"><div><h1 tabindex="-1">' +
    title +
    '</h1><div class="context">' +
    description +
    '</div></div><div class="actions">' +
    tools +
    "</div></div>"
  );
}
function overview() {
  const period = s.cfg.periods.gsc;
  const range = s.demo
    ? '<label class="picker">' +
      icon("CalendarDays", 16) +
      '<select id="range" aria-label="Demo reporting period">' +
      [7, 14, 28]
        .map((d) => option(String(d), "Jun " + (29 - d) + " – 28, 2026", days))
        .join("") +
      "</select>" +
      icon("ChevronDown", 14) +
      "</label>"
    : "<span>Search period " + h(period || "unknown") + "</span>";
  const title = heading(
    "Search visibility",
    "<span>" +
      icon("Globe2", 16) +
      h(s.site?.replace(/^https?:\/\//, "")) +
      "</span><span>" +
      fmt(s.total) +
      " pages</span>" +
      (s.demo
        ? '<span class="demo">Fictional demo</span>'
        : "<span>Local imports</span>"),
    range +
      btn(
        s.demo ? "tour" : "reset",
        s.demo ? "Guided tour" : "Reset project",
        s.demo ? "CirclePlay" : "RefreshCcw",
      ) +
      btn("imports", "Import data", "Upload", "primary"),
  );
  const warnings = s.demo
    ? ""
    : '<div class="callout">' +
      icon("Info") +
      "<span>" +
      fmt(s.held) +
      " held · " +
      fmt(s.rejected) +
      " rejected · " +
      fmt(s.quality) +
      " rows with field warnings. " +
      (s.counts.some((c) => !c)
        ? "Partial results. A source has no usable rows. "
        : "") +
      (!s.cfg.periods.ga4 || !s.cfg.periods.gsc
        ? "Period alignment unknown."
        : s.cfg.periods.ga4 !== s.cfg.periods.gsc
          ? "Reporting periods differ."
          : "Reporting periods align.") +
      "</span>" +
      btn(
        "validation",
        "Review data " + icon("ArrowRight", 15),
        undefined,
        "link",
      ) +
      "</div>";
  return (
    title +
    warnings +
    cards(s) +
    '<div class="scopeLine">' +
    h(s.context.note) +
    "</div>" +
    '<div class="split">' +
    chart(s, trend) +
    coverage(s) +
    '</div><section class="panel results"><div class="row panelHead"><div><h2>Priority opportunities</h2><p>' +
    fmt(s.ranked) +
    " pages with modeled click gains · " +
    fmt(s.technical) +
    " with technical findings</p></div>" +
    btn(
      "opportunities",
      "View all " + icon("ArrowRight", 16),
      undefined,
      "link",
    ) +
    "</div>" +
    tableView(s.top, "opportunities") +
    "</section>"
  );
}
function list() {
  const biz = view === "business",
    validation = view === "validation",
    opp = view === "opportunities";
  const choices = biz
    ? ["weak", "engagement", "incomplete"]
    : validation
      ? ["quality", "unmatched", "held", "rejected", "accepted", "aggregated"]
      : [
          "CTR",
          "Technical",
          "Ranking",
          "Links",
          "Content",
          "Outcomes",
          "Evidence",
        ];
  return (
    heading(
      biz
        ? "Business outcomes"
        : validation
          ? "Validation report"
          : opp
            ? "Search opportunities"
            : "Page intelligence",
      biz
        ? "GA4 · " +
            h(s.context.channel) +
            " · " +
            h(s.context.dim) +
            " · " +
            h(s.cfg.periods.ga4 || "Unknown period")
        : validation
          ? fmt(s.records) +
            " records · " +
            fmt(s.held) +
            " held · " +
            fmt(s.rejected) +
            " rejected · " +
            fmt(s.total - s.matched) +
            " pages without a full match"
          : opp
            ? fmt(s.opportunities) +
              " findings · " +
              fmt(s.ranked) +
              " ranked CTR scenarios · " +
              fmt(s.technical) +
              " pages with technical findings"
            : fmt(s.total) +
              " pages · Select a page to inspect source evidence and next steps.",
      (biz
        ? btn("settings", "Priorities", "SlidersHorizontal")
        : btn("method", "Methodology", "BookOpen")) +
        btn("exports", "Export", "Download", "primary"),
    ) +
    (biz
      ? businessPanel()
      : validation
        ? '<div class="callout">' +
          icon("Info") +
          "<span>" +
          fmt(s.quality) +
          " rows with field warnings. " +
          s.absent
            .map((a, i) =>
              a.length
                ? labels[sources[i]] +
                  " missing columns: " +
                  a.join(", ") +
                  ". "
                : "",
            )
            .join("") +
          "Check the validation CSV for all reasons.</span></div>"
        : "") +
    (opp
      ? '<div class="callout">' +
        btn("geoTab:3", "SEO and AI investigations", "Globe2", "link") +
        '<span>Compare observed answers with aligned search evidence.</span></div><div class="callout">' +
        icon("Info") +
        "<span>" +
        (s.cfg.scoring.enable && (s.demo || s.cfg.scoring.allow_custom_data)
          ? "Rank uses decision points. Open a page for the factors behind each action. " +
            s.context.note
          : "Click estimates are off. Other actions still use decision points. " +
            s.context.note) +
        "</span>" +
        btn("settings", "Assumptions", "SlidersHorizontal", "link") +
        "</div>"
      : "") +
    '<section class="panel results"><div class="filters"><label class="search">' +
    icon("Search") +
    '<input type="search" id="query" aria-label="Search results" placeholder="Search URLs or titles" value="' +
    h(query) +
    '"></label><select id="filter" aria-label="Filter results">' +
    option(
      "",
      biz ? "All pages" : "All " + (validation ? "records" : "findings"),
      filter,
    ) +
    choices
      .map((c) => option(c, c[0].toUpperCase() + c.slice(1), filter))
      .join("") +
    "</select>" +
    (validation
      ? ""
      : '<select id="sort" aria-label="Sort pages">' +
        option("", opp ? "Priority order" : "URL order", sort) +
        (biz
          ? [
              "sessions",
              "valid_engagement",
              "key_events",
              "event_density",
              "revenue",
            ]
          : ["clicks", "impressions", "sessions", "key_events"]
        )
          .map((k) => option(k, names[k] + " (high first)", sort))
          .join("") +
        "</select>") +
    '</div><div id="results" aria-live="polite"></div></section>'
  );
}
function fetchList() {
  send("list", { view, filter, sort, q: query, offset });
}
function detail(p: Page, records: Page[], findings: Page[]) {
  pageId = p.id;
  modal.dataset.weight = String(p.business_relevance);
  const groups: [string, string[]][] = [
    [
      "Search Console",
      [
        "clicks",
        "impressions",
        "ctr",
        "position",
        "position_weight",
        "reported_ctr",
      ],
    ],
    [
      "Google Analytics 4",
      [
        "sessions",
        "engaged_sessions",
        "engagement_rate",
        "key_events",
        "conversions",
        "revenue",
        "users",
        "active_users",
        "total_users",
        "avg_engagement_time",
        "avg_session_duration",
        "engagement_per_session",
      ],
    ],
    [
      "Screaming Frog",
      [
        "status_code",
        "indexability",
        "schema_status",
        "schema_types",
        "canonical",
        "canonical_state",
        "inlinks",
        "click_depth",
        "word_count",
        "h1",
        "meta_description",
      ],
    ],
  ];
  modal.dataset.effort = String(s.cfg.efforts?.[p.url] ?? 0);
  dialog(
    "Page intelligence",
    "<h3>" +
      h(p.title || path(p)) +
      '</h3><p class="url">' +
      h(p.url) +
      '</p><div class="block"><div class="row"><h3>Click scenario</h3>' +
      btn("settings", "Assumptions", "SlidersHorizontal", "link") +
      "</div><p>" +
      (p.expected_ctr != null
        ? fmt(p.impressions) +
          " × (" +
          pct(p.expected_ctr) +
          " assumed − " +
          pct(p.margin) +
          " buffer) − " +
          fmt(p.clicks) +
          " observed, floored at zero."
        : "No estimate. " + h(p.score_reason) + ".") +
      "</p><strong>" +
      fmt(p.missed_clicks, 2) +
      " estimated clicks · " +
      fmt(p.business_relevance, 2) +
      "× relevance · " +
      fmt(p.priority_score, 2) +
      " CLI click points</strong></div>" +
      "<h3>GA4 business evidence</h3><p>" +
      h(s.context.note) +
      "</p><p>" +
      fmt(p.sessions) +
      " sessions · " +
      pct(p.valid_engagement) +
      " engagement · " +
      fmt(p.key_events, 2) +
      " key events · " +
      fmt(p.event_density, 2) +
      " per 100 sessions · " +
      fmt(p.revenue, 2) +
      " revenue (" +
      h(p.currency || "currency unknown") +
      ").</p>" +
      "<h3>Recommended actions</h3>" +
      (findings
        .map(
          (a) =>
            "<article><strong>" +
            "#" +
            a.priority_rank +
            " · " +
            h(a.title) +
            " · " +
            fmt(a.points, 2) +
            " points" +
            "</strong><p>" +
            h(a.evidence) +
            ". " +
            h(a.why) +
            " " +
            h(a.measure) +
            "</p><small>" +
            h(a.limit) +
            " " +
            (a.kind === "CTR"
              ? fmt(p.missed_clicks, 2) + " modeled clicks."
              : "Lift unknown.") +
            '</small><p class="math">' +
            h(factors(p, a, s.cfg).explanation) +
            "</p><small>" +
            "</small></article>",
        )
        .join("") ||
        "<p>No rule triggered. Check source completeness before drawing conclusions.</p>") +
      "<h3>Source evidence</h3><p>GSC " +
      h(p.gsc_period) +
      " · GA4 " +
      h(p.ga4_period) +
      " · " +
      h(p.ga4_dimension) +
      " · Currency " +
      h(p.currency || "unknown") +
      ". These sources do not establish attribution.</p>" +
      groups
        .map(
          ([label, keys]) =>
            "<details open><summary>" +
            label +
            "</summary><dl>" +
            keys
              .map(
                (k) =>
                  "<dt>" +
                  h(k.replaceAll("_", " ")) +
                  "</dt><dd>" +
                  h(
                    p[k] == null || p[k] === ""
                      ? p[k + "_state"] || "Unavailable"
                      : k.includes("ctr") || k === "engagement_rate"
                        ? pct(p[k])
                        : typeof p[k] === "number"
                          ? fmt(p[k], 3)
                          : p[k],
                  ) +
                  (p[k] != null && p[k + "_state"] === "partial"
                    ? " (partial)"
                    : "") +
                  "</dd>",
              )
              .join("") +
            "</dl></details>",
        )
        .join("") +
      "<details><summary>Source records (first 50)</summary>" +
      records
        .map(
          (r) =>
            "<p>" +
            h(r.source) +
            " #" +
            r.record +
            " · " +
            h(r.disposition) +
            " " +
            h(r.reason) +
            "</p>",
        )
        .join("") +
      "</details>",
    "detail",
  );
}
function importCard(k: Source, i: number) {
  const f = drafts[k];
  return (
    '<section class="panel drop" data-source="' +
    k +
    '"><div class="source">' +
    srcIcon(i) +
    "<h2>" +
    labels[k] +
    '</h2></div><label class="zone">' +
    icon(f ? "FileCheck2" : "FileSpreadsheet", 26) +
    "<strong>" +
    h(f?.name || "Drop a file here") +
    "</strong><small>" +
    (f
      ? fmt(f.count) + " records · Replace file"
      : constrained
        ? "or choose CSV"
        : "or choose CSV or XLSX") +
    '</small><input id="file-' +
    k +
    '" type="file" accept="' +
    (constrained ? ".csv" : ".csv,.xlsx") +
    '" aria-label="' +
    labels[k] +
    ' file"></label>' +
    (f
      ? "<details open><summary>Field mapping</summary>" +
        ["url", ...schema.fields[k]]
          .map(
            (key) =>
              '<label class="map">' +
              h(key.replaceAll("_", " ")) +
              '<select data-map="' +
              k +
              ":" +
              key +
              '">' +
              option("", "Unmapped", f.map[key]) +
              f.header
                .map((v: string, j: number) =>
                  option(String(j), j + 1 + " · " + v, f.map[key]),
                )
                .join("") +
              "</select></label>",
          )
          .join("") +
        '</details><details><summary>Preview first three records</summary><div class="scroll" tabindex="0"><table>' +
        [f.header, ...f.rows]
          .map(
            (row) =>
              "<tr>" +
              row
                .map((v: string) => "<td>" + h(v.slice(0, 160)) + "</td>")
                .join("") +
              "</tr>",
          )
          .join("") +
        "</table></div></details>"
      : "") +
    "</section>"
  );
}
function refreshCard(k: Source) {
  const panel = main.querySelector<HTMLElement>('[data-source="' + k + '"]');
  if (!panel) return;
  panel.outerHTML = importCard(k, sources.indexOf(k));
  field("confirmed").checked = false;
  $("#sizeWarning").hidden = !largeProject();
}
function largeProject() {
  return Object.values(drafts).some(
    (f) => f.count > limits(constrained).rows * 0.8,
  );
}
function studio() {
  const cards = sources.map(importCard).join("");
  return (
    heading(
      "Data import studio",
      (constrained ? "Touch or limited memory device. " : "") +
        limits(constrained).guide,
      btn("clear", "Clear files", "RefreshCcw") +
        btn("apply", "Analyze files", "ArrowRight", "primary"),
    ) +
    '<div class="callout">' +
    icon("ShieldCheck") +
    '<span>Analyzing new source files clears AI records. Export them first. Files stay in this tab. Select a URL and at least one other field per source. Use values only. Split larger files into matching URL groups before import. Reload to clear everything.</span></div><div class="three">' +
    cards +
    "</div>" +
    '<div class="callout" id="sizeWarning" ' +
    (largeProject() ? "" : "hidden") +
    ">Near the file limit. Export any previous analysis before proceeding. Cancel and reset clears the tab.</div>" +
    '<section class="panel options"><h2>Reporting scope</h2><div class="formgrid"><label>Site origin for relative paths<input id="base" type="url" placeholder="https://example.com" value="' +
    h(cfg.site.base_url) +
    '"></label><label>Revenue currency<input id="currency" maxlength="3" placeholder="USD" value="' +
    h(cfg.aggregation.currency) +
    '"></label>' +
    (["gsc", "ga4"] as const)
      .map(
        (k) =>
          "<fieldset><legend>" +
          labels[k] +
          "</legend>" +
          ["Start", "End"]
            .map(
              (x, i) =>
                "<label>" +
                x +
                '<input type="date" id="' +
                k +
                i +
                '" value="' +
                h(cfg.periods[k]?.split("/")[i]) +
                '"></label>',
            )
            .join("") +
          "</fieldset>",
      )
      .join("") +
    "</div><p>Leave both dates blank if unknown. Different periods remain separate. Repeated URLs are held by default.</p>" +
    '<div class="formgrid"><label>GA4 traffic scope<select id="channel">' +
    ["Unspecified", "All channels", "Organic search", "Other segment"]
      .map((x) => option(x, x, cfg.channel))
      .join("") +
    '</select></label><label>GA4 URL dimension<select id="dimension">' +
    ["", "Landing page", "Page"]
      .map((x) => option(x, x || "Use recognized header", cfg.dimension))
      .join("") +
    '</select></label></div><label class="check"><input type="checkbox" id="confirmed" ' +
    (cfg.confirmed ? "checked" : "") +
    ">I verified the GA4 dimension, filters, session and event definitions, and a single currency where applicable.</label><p>Confirm scope to calculate outcome rates. Only landing pages support aggregate session and revenue reporting. No organic attribution is inferred.</p>" +
    "<details><summary>Matching and aggregation</summary>" +
    (
      [
        ["strip_tracking", "Remove utm_ parameters"],
        ["force_https", "Treat HTTP as HTTPS"],
        ["strip_trailing_slash", "Remove trailing slashes"],
        ["gsc_disjoint", "I verified GSC partitions do not overlap"],
        ["ga4_disjoint", "I verified GA4 partitions do not overlap"],
      ] as const
    )
      .map(
        ([k, label]) =>
          '<label class="check"><input id="' +
          k +
          '" type="checkbox" ' +
          ({ ...cfg.site, ...cfg.aggregation }[k] ? "checked" : "") +
          ">" +
          label +
          "</label>",
      )
      .join("") +
    "</details></section>"
  );
}
function sync() {
  if (view !== "imports" || !field("base")) return;
  cfg.channel = field("channel").value;
  cfg.dimension = field("dimension").value;
  cfg.confirmed = field("confirmed").checked;
  cfg.site.base_url = field("base").value.trim() || null;
  cfg.aggregation.currency =
    field("currency").value.trim().toUpperCase() || null;
  for (const k of ["gsc", "ga4"] as const) {
    const a = field(k + "0").value,
      b = field(k + "1").value;
    cfg.periods[k] = a || b ? a + "/" + b : null;
  }
  for (const key of [
    "strip_tracking",
    "force_https",
    "strip_trailing_slash",
  ] as const)
    cfg.site[key] = field(key).checked;
  for (const k of ["gsc_disjoint", "ga4_disjoint"] as const)
    cfg.aggregation[k] = field(k).checked;
}
function apply() {
  sync();
  if (Object.keys(drafts).length !== 3)
    return alertUser("Choose all three sources before analysis.");
  if (cfg.aggregation.currency && !/^[A-Z]{3}$/.test(cfg.aggregation.currency))
    return alertUser("Use a three-letter currency code.");
  for (const period of Object.values(cfg.periods))
    if (period) {
      const [start, end] = period.split("/");
      if (!start || !end || start > end)
        return alertUser(
          "Enter a complete reporting period with the start on or before the end.",
        );
    }
  send("apply", {
    maps: Object.fromEntries(sources.map((k) => [k, drafts[k]!.map])),
    cfg,
  });
}
function exportsView() {
  return (
    heading(
      "Export center",
      s.demo
        ? "Fictional project · HTML and CSV files"
        : "Local project · HTML and CSV files",
    ) +
    '<section class="panel options row"><div><h2>Executive review</h2><p>Search visibility, reliability, business outcomes and five leading actions. Open the downloaded HTML to print or save as PDF.</p></div>' +
    btn("download:executive", "Executive report", "FileText", "primary") +
    '</section><div class="three">' +
    [
      [
        "pages",
        "Visibility dataset",
        "Files",
        fmt(s.total) +
          " pages with observed metrics, evidence states and scenario fields.",
      ],
      [
        "validation",
        "Validation report",
        "FileCheck2",
        fmt(s.records) +
          " source rows with match status, duplicate holds and rejection reasons.",
      ],
      [
        "actions",
        "Prioritized action plan",
        "Target",
        fmt(s.opportunities) +
          " ranked and review-only findings with evidence, actions and follow-up measures.",
      ],
    ]
      .map(
        ([key, title, i, info]) =>
          '<section class="panel options export">' +
          icon(i as Icon, 25) +
          "<h2>" +
          title +
          "</h2><p>" +
          info +
          "</p>" +
          btn(
            "download:" + key,
            "Download CSV",
            "Download",
            "primary",
            "Download CSV for " + title,
          ) +
          "</section>",
      )
      .join("") +
    '</div><section class="panel options"><h2>Export privacy</h2><p>Query strings and fragments are hidden by default. This may make distinct pages look identical. Review paths, titles and other text for sensitive information before sharing.</p><label class="check"><input id="full" type="checkbox">Include URL queries and fragments</label></section>'
  );
}
function method() {
  dialog(
    "Methodology",
    "<h3>Visibility rules · 1.1</h3><p>Source coverage counts unique pages across the union of all three files. We retain path case and functional queries. Review held duplicates and canonical conflicts before acting.</p>" +
      Object.entries(names)
        .map(
          ([k, v]) =>
            "<article><strong>" +
            v +
            "</strong><p>" +
            defs[k] +
            "</p></article>",
        )
        .join("") +
      "<h3>Scenario assumptions</h3><p>" +
      h(s.cfg.scoring.benchmark) +
      ". We interpolate between adjacent positions from 1 to 20. With at least 5 impressions and valid evidence, estimated clicks equal impressions × (assumed CTR − buffer) minus observed clicks, floored at zero. CLI click points equal estimated clicks × relevance. Action rank uses a separate decision model. This is a scenario, not a traffic forecast.</p><dl>" +
      Object.entries(s.cfg.scoring.curve)
        .map(([k, v]) => "<dt>Position " + k + "</dt><dd>" + pct(v) + "</dd>")
        .join("") +
      "</dl>" +
      "<p>Technical findings use HTTP status, indexability and explicit schema observations. Ranking review uses positions above 10 through 20 and at least 1,000 impressions. Link review requires fewer than four inlinks and at least 1,000 impressions. Outcome review needs confirmed scope, at least 100 sessions and event density below your target or engagement below 50%. Content review uses positions 4–10, at least 1,000 impressions and CTR below 3%.</p>" +
      btn("settings", "Adjust assumptions", "SlidersHorizontal") +
      '<p>Only the fictional project includes daily totals and a prior period. All imported measurements come from your files. No data leaves this tab.</p><a href="https://www.strategicaileader.com/" target="_blank" rel="noreferrer">StrategicAILeader.com</a><details><summary>Open-source notices</summary><pre>' +
      h(LICENSES) +
      "</pre></details>",
    "method",
  );
}
function settings() {
  const c = s.cfg.scoring;
  dialog(
    "Scenario assumptions",
    "<p>" +
      h(c.benchmark) +
      '. Inspect the position curve in Methodology. The benchmark is illustrative and may overstate real opportunities.</p><label class="check"><input id="enabled" type="checkbox" ' +
      (c.enable && (s.demo || c.allow_custom_data) ? "checked" : "") +
      '>Enable modeled clicks</label><label>CTR buffer in percentage points<input type="number" id="margin" min="0" max="100" step="any" value="' +
      c.margin * 100 +
      '"></label>' +
      priorityForm() +
      (pageId != null
        ? '<label>Business relevance for this page<input id="weight" type="number" min="0.01" max="100" step="any" value="' +
          modal.dataset.weight +
          '"></label><label>Page effort<select id="effort">' +
          ["Unset", "Low", "Medium", "High"]
            .map((x, i) => option(String(i), x, modal.dataset.effort))
            .join("") +
          "</select></label><p>Relevance changes the rank, never the estimated clicks.</p>"
        : "") +
      btn("recalc", "Apply assumptions", "Check", "primary"),
    "settings",
  );
}
const steps = [
  [
    "overview",
    "Start with source coverage",
    "Compare the four metrics with the previous period. Open the chart table to inspect daily values.",
  ],
  [
    "validation",
    "Check the evidence",
    "Filter for held records. A repeated GA4 URL needs a partition check before its sessions can be counted.",
  ],
  [
    "opportunities",
    "Choose a candidate",
    "Find the first ranked page. Compare its observed CTR with the modeled opportunity.",
  ],
  [
    "pages",
    "Inspect one page",
    "Open a page and check its sources. Adjust relevance to test how priority changes without changing clicks.",
  ],
  [
    "exports",
    "Take the next step",
    "Download the action plan and identify the measurement you would use to test the first recommendation.",
  ],
];
function render() {
  shell();
  if (view === "geo") {
    if (geo) showGeo();
    else {
      main.innerHTML = '<h1 tabindex="-1">AI search intelligence</h1>';
      askGeo();
    }
    return;
  }
  const guide =
    tour < 0
      ? ""
      : '<section class="guide"><div><strong>' +
        (tour + 1) +
        " / 5 · " +
        steps[tour][1] +
        "</strong><p>" +
        steps[tour][2] +
        '</p></div><div class="actions">' +
        (tour ? ib("backstep", "Previous step", "ChevronLeft") : "") +
        btn("step", tour === 4 ? "Finish" : "Next step", "ArrowRight") +
        ib("end", "End tour", "X") +
        "</div></section>";
  main.innerHTML =
    guide +
    (view === "overview"
      ? overview()
      : view === "imports"
        ? studio()
        : view === "exports"
          ? exportsView()
          : list());
  if (["opportunities", "validation", "pages", "business"].includes(view))
    fetchList();
  document.title = $("h1").textContent + " | SAL Search Visibility Workbench";
}
function go(v: string, guide = false) {
  sync();
  dismiss();
  request++;
  pageId = null;
  view = v;
  offset = 0;
  query = filter = sort = "";
  alertUser("");
  if (!guide) tour = -1;
  render();
  window.scrollTo(0, 0);
  $("h1").focus({ preventScroll: true });
}
function run(cmd: string) {
  const [action, key] = cmd.split(":");
  if (nav.some((n) => n[0] === action) || action === "validation")
    return go(action);
  switch (action) {
    case "geoTab":
      geoTab = Number(key);
      geoGuide = false;
      go("geo");
      break;
    case "geoGuide":
      geoGuide = true;
      geoTab = 0;
      go("geo");
      break;
    case "geoAdvance":
      if (geoTab === 4) geoGuide = false;
      else geoTab++;
      go("geo");
      break;
    case "geoFindings": {
      const body = [
        [
          "subject",
          "signal",
          "rule",
          "action",
          "limit",
          "observations",
          "referrals",
        ],
        ...geo!.findings.map((f) => [
          f.subject,
          f.signal,
          f.rule,
          f.action,
          f.limit,
          geo!.selected ?? "",
          geo!.range ?? "",
        ]),
      ];
      const content = body
        .map((row) =>
          row
            .map((x) => '"' + String(safe(x)).replaceAll('"', '""') + '"')
            .join(","),
        )
        .join("\r\n");
      const a = document.createElement("a");
      a.href = URL.createObjectURL(
        new Blob(["\uFEFF", content], { type: "text/csv" }),
      );
      a.download = geo!.demo
        ? "sal-demo-investigations.csv"
        : "sal-investigations.csv";
      a.click();
      setTimeout(() => URL.revokeObjectURL(a.href), 30000);
      break;
    }
    case "geoRecord": {
      const row = geo!.active[Number(key)];
      dialog(
        "Response evidence",
        "<dl>" +
          Object.entries(row)
            .map(
              ([k, v]) =>
                "<dt>" + h(k) + "</dt><dd>" + h(v || "No entry") + "</dd>",
            )
            .join("") +
          "</dl>",
      );
      break;
    }
    case "geoBlank":
      geoOffset = 0;
      geoQuery = "";
      askGeo({ action: "blank" });
      break;
    case "geoEntry":
      dialog("Record an observation", entry());
      break;
    case "geoRules":
      dialog(
        "AI referral sources",
        '<p>Enter exact referral hostnames. Changes reclassify all periods in this tab. Blank removes all matches.</p><label>Hosts separated by commas<textarea rows="6" id="aiRules">' +
          h(geo!.rules.join(", ")) +
          '</textarea></label><p id="geoError" role="alert"></p>' +
          btn("geoApply", "Apply rules", "Check", "primary"),
      );
      break;
    case "geoApply":
      askGeo({ action: "rules", value: field("aiRules").value });
      break;
    case "geoTemplate":
    case "geoSave":
      askGeo({ action: "save", kind: key, template: action === "geoTemplate" });
      break;
    case "diagnose":
      dialog("Discoverability evidence", diagnostic(geo!, Number(key)));
      break;
    case "geoFind":
      geoOffset = 0;
      geoQuery = field("geoQuery").value;
      askGeo();
      break;
    case "geoPrev":
    case "geoNext":
      geoOffset += action === "geoNext" ? 15 : -15;
      askGeo();
      break;
    case "close":
      dismiss();
      pageId = null;
      break;
    case "menu":
      dialog(
        "Navigation",
        '<div class="mobile">' +
          navItems() +
          btn("method", "Methodology", "BookOpen") +
          "</div>",
      );
      break;
    case "theme":
      root.dataset.theme = root.dataset.theme === "dark" ? "light" : "dark";
      shell();
      $('[data-do="theme"]').focus();
      break;
    case "method":
      pageId = null;
      method();
      break;
    case "settings":
      settings();
      break;
    case "recalc": {
      const weight = pageId == null ? 1 : field("weight").valueAsNumber,
        margin = field("margin").valueAsNumber / 100;
      if (!(weight >= 0.01 && weight <= 100 && margin >= 0 && margin <= 1)) {
        const bad = field(!(margin >= 0 && margin <= 1) ? "margin" : "weight");
        bad.required = true;
        bad.reportValidity();
        return;
      }
      for (const el of modal.querySelectorAll<HTMLInputElement>("input"))
        if (!el.reportValidity()) return;
      const asOf = field("asOf").value;
      if (
        asOf &&
        Object.values(s.cfg.periods).some((x) => x && asOf < x.split("/")[1])
      ) {
        field("asOf").setCustomValidity(
          "Choose a date on or after both reporting periods.",
        );
        field("asOf").reportValidity();
        field("asOf").setCustomValidity("");
        return;
      }
      send("score", {
        asOf,
        target: field("target").valueAsNumber,
        weights: Object.fromEntries(
          Object.keys(weights).map((k) => [
            k,
            field("factor-" + k).valueAsNumber,
          ]),
        ),
        effort: pageId == null ? 0 : Number(field("effort").value),
        enabled: field("enabled").checked,
        margin,
        id: pageId,
        weight,
      });
      dismiss();
      break;
    }
    case "below":
      field("filter").value = "weak";
      field("filter").dispatchEvent(new Event("change", { bubbles: true }));
      field("filter").focus();
      break;
    case "series":
      dialog("Daily observations", dailyRows(s));
      break;
    case "trend":
      trend = key;
      $(".trends").outerHTML = chart(s, key);
      $('[data-do="trend:' + key + '"]').focus();
      break;
    case "tour":
      tour = 0;
      go("overview", true);
      break;
    case "backstep":
      tour--;
      go(steps[tour][0], true);
      break;
    case "step":
      tour++;
      if (tour < 5) {
        go(steps[tour][0], true);
        break;
      }
      tour = -1;
      go("overview");
      break;
    case "end":
      tour = -1;
      render();
      break;
    case "def":
      dialog(
        names[key] ||
          (key === "coverage" ? "Source coverage" : "Estimated clicks"),
        "<p>" +
          defs[key] +
          "</p>" +
          btn("method", "Read methodology", "BookOpen"),
      );
      break;
    case "page":
      send("page", { id: Number(key) });
      break;
    case "next":
    case "prev":
      offset += action === "next" ? 12 : -12;
      fetchList();
      $("#query").focus();
      break;
    case "apply":
      apply();
      break;
    case "clear":
      sync();
      drafts = {};
      send("clear");
      alertUser("");
      render();
      break;
    case "cancel":
      worker.terminate();
      location.reload();
      break;
    case "reset":
      dialog(
        "Reset local project?",
        "<p>This clears all imported files and restores the fictional demo.</p>" +
          btn("cancel", "Clear and reset", "RefreshCcw", "primary"),
      );
      break;
    case "download":
      send("export", { full: field("full").checked, kind: key });
      break;
  }
}
document.addEventListener("click", (e) => {
  const el = e.target as Element;
  const cmd = el.closest<HTMLElement>("[data-do]")?.dataset.do;
  if (cmd) run(cmd);
  else if (el.closest("[data-row]"))
    run("page:" + el.closest<HTMLElement>("[data-row]")!.dataset.row);
});
modal.oncancel = () => {
  pageId = null;
};
document.addEventListener("input", (e) => {
  const t = e.target as HTMLInputElement;
  if (t.id === "query") {
    query = t.value;
    offset = 0;
    fetchList();
  }
});
function preview(src: string, file: File) {
  sync();
  cfg.confirmed = false;
  send("preview", { src, file });
}
document.addEventListener("submit", (e) => {
  if ((e.target as HTMLElement).id !== "geoForm") return;
  e.preventDefault();
  geoOffset = 0;
  askGeo({
    action: "manual",
    kind: "observations",
    row: Object.fromEntries(new FormData(e.target as HTMLFormElement)),
  });
});
document.addEventListener("change", (e) => {
  const t = e.target as HTMLInputElement;
  if (t.dataset.geo && t.files?.[0]) {
    geoOffset = 0;
    geoQuery = "";
    askGeo({ action: "import", kind: t.dataset.geo, file: t.files[0] });
    t.value = "";
    return;
  }
  if (t.id === "geoRange" || t.id === "refRange") {
    geoOffset = 0;
    askGeo({ [t.id === "geoRange" ? "window" : "range"]: t.value });
    return;
  }
  if (view === "imports") alertUser("");
  if (view === "imports" && t.id !== "confirmed")
    field("confirmed").checked = false;
  if (t.id === "range") {
    days = Number(t.value);
    send("demo", { days });
  }
  if (t.id === "sort" || t.id === "filter") {
    filter = field("filter").value;
    sort = field("sort")?.value || "";
    offset = 0;
    fetchList();
  }
  if (t.files?.length) preview(t.id.slice(5), t.files[0]);
  if (t.dataset.map) {
    const [src, k] = t.dataset.map.split(":"),
      map = drafts[src as Source]!.map;
    if (t.value === "") delete map[k];
    else map[k] = Number(t.value);
  }
});
document.addEventListener("dragover", (e) => e.preventDefault());
document.addEventListener("drop", (e) => {
  e.preventDefault();
  const src = (e.target as Element).closest<HTMLElement>("[data-source]")
    ?.dataset.source;
  if (src && e.dataTransfer?.files.length)
    preview(src, e.dataTransfer.files[0]);
});
main.addEventListener("pointermove", (e) => {
  const lines = (e.target as Element).closest(".lines");
  const tip = $("#tip");
  if (!tip) return;
  if (!lines) {
    tip.hidden = true;
    return;
  }
  const bounds = lines.getBoundingClientRect(),
    n = s.daily.length / 2,
    i = Math.max(
      0,
      Math.min(
        n - 1,
        Math.round(((e.clientX - bounds.left) / bounds.width) * (n - 1)),
      ),
    );
  tip.hidden = false;
  tip.style.left =
    Math.max(0, Math.min(bounds.width - 148, e.clientX - bounds.left - 70)) +
    "px";
  tip.innerHTML =
    "<strong>Jun " +
    (29 - n + i) +
    "</strong><br>Current " +
    val(trend, s.daily[n + i][trend]) +
    "<br>Previous " +
    val(trend, s.daily[i][trend]);
});
root.dataset.theme = matchMedia("(prefers-color-scheme:dark)").matches
  ? "dark"
  : "light";
start();
function priorityForm() {
  return (
    '<h3>Decision points</h3><p>Each action starts at 10 points. Change the weights from 0 (off) to 2 (double). Set page relevance and effort from page details.</p><div class="formgrid">' +
    Object.entries(labelsForWeights)
      .map(
        ([k, label]) =>
          "<label>" +
          label +
          '<input required type="number" id="factor-' +
          k +
          '" min="0" max="2" step="any" value="' +
          (s.cfg.weights ?? weights)[k as keyof typeof weights] +
          '"></label>',
      )
      .join("") +
    '<label>Target events per 100 sessions<input type="number" required id="target" min="0" max="10000" step="any" value="' +
    (s.cfg.target ?? 3) +
    '"></label><label>Review date for age discount<input type="date" id="asOf" value="' +
    h(s.cfg.asOf) +
    '"></label></div><details><summary>How factors work</summary><p>Add up to 60 click points or 10, 20 or 30 severity points for markup, indexability or HTTP errors. Multiply by page relevance. At weight 1, missing fields reduce points by up to half and age by up to a quarter over 180 days. Divide by 1 plus half the effort level (1–3). Unknown age and unset effort have no penalty. Equal scores favor more modeled clicks, then URL order. Only change assumptions you can justify.</p></details>'
  );
}
function businessPanel() {
  const b = s.bi;
  const cards = [
    [
      "Landing sessions",
      b.sessionN ? fmt(b.sessions) : "N/A",
      fmt(b.sessionN) + " pages with session counts",
    ],
    [
      "Engagement",
      pct(b.base ? b.engaged / b.base : null),
      fmt(b.engaged) + " engaged of " + fmt(b.base) + " eligible sessions",
    ],
    [
      "Events per 100",
      b.eventBase ? fmt((b.events / b.eventBase) * 100, 2) : "N/A",
      fmt(b.events) + " events across " + fmt(b.eventBase) + " sessions",
    ],
    [
      "Reported revenue",
      b.revenueN ? fmt(b.revenue, 2) : "N/A",
      b.revenueN
        ? h(s.cfg.aggregation.currency) + " · " + fmt(b.revenueN) + " pages"
        : "Requires landing scope and currency",
    ],
  ];
  return (
    '<div class="cards business">' +
    cards
      .map(
        ([label, value, hint]) =>
          '<section class="panel metric"><h2>' +
          label +
          "</h2><strong>" +
          value +
          "</strong><small>" +
          (value === "N/A" ? "No eligible total" : hint) +
          "</small></section>",
      )
      .join("") +
    '</div><section class="panel options signals"><div class="row"><h2>' +
    (b.eligible
      ? fmt(b.weak) + " of " + fmt(b.eligible) + " eligible pages below target"
      : "Event comparison unavailable") +
    "</h2>" +
    (b.weak ? btn("below", "Review pages", "ArrowRight", "link") : "") +
    '</div><div class="band" aria-hidden="true"><i style="width:' +
    (100 * b.weak) / s.total +
    '%"></i><b style="width:' +
    (100 * (b.eligible - b.weak)) / s.total +
    '%"></b></div><div class="legend3"><span>' +
    b.weak +
    " below target</span><span>" +
    (b.eligible - b.weak) +
    " at or above</span><span>" +
    (s.total - b.eligible) +
    " insufficient evidence</span></div><p>Review pages with at least 100 sessions and fewer than " +
    fmt(s.cfg.target ?? 3, 2) +
    " key events per 100 sessions. A session may contain multiple events. Check tracking before changing the page.</p><p>" +
    h(s.context.note) +
    " " +
    b.conflicts +
    " engagement conflicts excluded from engagement totals. Only verified landing data contributes to the cards.</p>" +
    (s.demo
      ? "<details><summary>Three fictional follow-up examples</summary>" +
        examples
          .map(
            ([title, name, body]) =>
              "<article><strong>" +
              title +
              " · " +
              name +
              "</strong><p>" +
              body +
              "</p></article>",
          )
          .join("") +
        "</details>"
      : "") +
    "</section>"
  );
}
