import {
  LayoutDashboard,
  Target,
  Files,
  Upload,
  Download,
  BookOpen,
  Moon,
  Sun,
  Play,
  CalendarDays,
  Globe2,
  ChevronDown,
  ArrowUpRight,
  ArrowDownRight,
  MousePointerClick,
  Eye,
  Percent,
  Flag,
  ArrowRight,
  ChevronRight,
  Info,
  ChartNoAxesColumn,
  Search,
  ScanLine,
  Table2,
  X,
  Menu,
  ShieldCheck,
  Check,
  ArrowLeft,
  ChevronLeft,
  TriangleAlert,
  FileSpreadsheet,
  SlidersHorizontal,
  RefreshCcw,
  FileText,
  Link2,
  Database,
  ExternalLink,
  HelpCircle,
  ArrowUpDown,
  CheckCircle2,
  Clock3,
  FileCheck2,
  PanelRightOpen,
  ChartLine,
  CirclePlay,
  ArrowUp,
  ArrowDown,
  Focus,
} from "lucide";
import { labels, type Summary } from "./project.ts";
import { sources, type Page } from "./engine.ts";
const icons = {
  LayoutDashboard,
  Target,
  Files,
  Upload,
  Download,
  BookOpen,
  Moon,
  Sun,
  Play,
  CalendarDays,
  Globe2,
  ChevronDown,
  ArrowUpRight,
  ArrowDownRight,
  MousePointerClick,
  Eye,
  Percent,
  Flag,
  ArrowRight,
  ChevronRight,
  Info,
  ChartNoAxesColumn,
  Search,
  ScanLine,
  Table2,
  X,
  Menu,
  ShieldCheck,
  Check,
  ArrowLeft,
  ChevronLeft,
  TriangleAlert,
  FileSpreadsheet,
  SlidersHorizontal,
  RefreshCcw,
  FileText,
  Link2,
  Database,
  ExternalLink,
  HelpCircle,
  ArrowUpDown,
  CheckCircle2,
  Clock3,
  FileCheck2,
  PanelRightOpen,
  ChartLine,
  CirclePlay,
  ArrowUp,
  ArrowDown,
  Focus,
};
export type Icon = keyof typeof icons;
export const h = (s: unknown) =>
  String(s ?? "")
    .replaceAll("&", "&amp;")
    .replaceAll("<", "&lt;")
    .replaceAll(">", "&gt;")
    .replaceAll('"', "&quot;")
    .replaceAll("'", "&#39;");
export const icon = (i: Icon, n = 18) =>
  '<svg aria-hidden="true" width="' +
  n +
  '" height="' +
  n +
  '" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.85" stroke-linecap="round" stroke-linejoin="round">' +
  icons[i]
    .map(
      ([tag, a]) =>
        "<" +
        tag +
        " " +
        Object.entries(a)
          .map(([k, v]) => k + '="' + v + '"')
          .join(" ") +
        "/>",
    )
    .join("") +
  "</svg>";
export const fmt = (n: number | null, d = 0) =>
  n == null ? "N/A" : n.toLocaleString("en-US", { maximumFractionDigits: d });
export const pct = (n: number | null) =>
  n == null ? "N/A" : (n * 100).toFixed(2) + "%";
export const path = (p: Page) =>
  p.url.replace(/^https?:\/\/[^/]+/, "").split("?")[0] || "/";
export const btn = (
  cmd: string,
  text: string,
  ic?: Icon,
  style = "btn",
  label?: string,
) =>
  '<button type="button" class="' +
  style +
  '" data-do="' +
  cmd +
  (label ? '" aria-label="' + h(label) : "") +
  '">' +
  (ic ? icon(ic) : "") +
  text +
  "</button>";
export const ib = (cmd: string, label: string, ic: Icon) =>
  '<button type="button" aria-label="' +
  label +
  '" title="' +
  label +
  '" class="ib" data-do="' +
  cmd +
  '">' +
  icon(ic, 20) +
  "</button>";
export const option = (value: string, name: string, chosen: unknown) =>
  '<option value="' +
  h(value) +
  '" ' +
  (String(chosen) === value ? "selected" : "") +
  ">" +
  h(name) +
  "</option>";
export const srcIcon = (n: number) =>
  '<span class="source-icon i' +
  n +
  '">' +
  icon((["ScanLine", "Search", "ChartNoAxesColumn"] as Icon[])[n], 20) +
  "</span>";
export const defs: Record<string, string> = {
  clicks:
    "Search & click totals come from accepted GSC rows with recorded clicks. Unavailable counts stay blank.",
  impressions:
    "Recorded appearances in Google Search, summed over accepted pages with impressions.",
  ctr: "Total clicks divided by impressions across pages with complete, valid pairs and positive impressions.",
  key_events:
    "Sum of reported GA4 key events across supported rows. This does not establish organic attribution.",
  conversions:
    "Sum of legacy GA4 conversion counts. This is separate from key events.",
  sessions:
    "Sessions require confirmed landing-page scope. Page rows can count the same visit more than once.",
  estimated:
    "Unweighted scenario clicks at a given position. The assumed CTR curve does not predict actual lift.",
  coverage:
    "Pages with a usable URL record from this source divided by all distinct pages. Individual fields can still be missing.",
};
export const names: Record<string, string> = {
  clicks: "Search clicks",
  impressions: "Impressions",
  ctr: "Average CTR",
  key_events: "Key events",
  conversions: "Conversions",
  sessions: "Sessions",
  revenue: "Revenue",
  valid_engagement: "Engagement",
  event_density: "Events per 100",
};
export const val = (k: string, v: number | null) =>
  k === "ctr" ? pct(v) : fmt(v, 2);
export const total = (d: Page[], k: string): number =>
  k === "ctr"
    ? total(d, "clicks") / total(d, "impressions")
    : d.reduce((s, x) => s + x[k], 0);
const line = (
  data: number[],
  w: number,
  height: number,
  max: number,
  min = 0,
) => {
  const points = data.map((v, i) => [
    (i * w) / (data.length - 1),
    height - ((v - min) * height) / (max - min || 1),
  ]);
  return points.reduce((s, [x, y], i) => {
    if (!i) return "M" + x + " " + y;
    const [a, b] = points[i - 1],
      dx = (x - a) * 0.36;
    return (
      s +
      " C" +
      (a + dx) +
      " " +
      b +
      " " +
      (x - dx) +
      " " +
      y +
      " " +
      x +
      " " +
      y
    );
  }, "");
};
function spark(d: number[], id: number) {
  const shape = line(d, 104, 36, Math.max(...d) * 1.01, Math.min(...d) * 0.95);
  return (
    '<svg class="spark" viewBox="0 -3 104 46" aria-hidden="true"><defs><linearGradient id="s' +
    id +
    '" x2="0" y2="1"><stop stop-color="currentColor" stop-opacity=".23"/><stop offset="1" stop-color="currentColor" stop-opacity="0"/></linearGradient></defs><path fill="url(#s' +
    id +
    ')" d="' +
    shape +
    ' L104 43 H0Z"/><path d="' +
    shape +
    '" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round"/></svg>'
  );
}
export function cards(s: Summary) {
  const outcome = s.totals.key_events_count
    ? "key_events"
    : s.totals.conversions_count
      ? "conversions"
      : "sessions";
  return (
    '<div class="cards">' +
    ["clicks", "impressions", "ctr", outcome]
      .map((k, i) => {
        const d = s.daily.slice(s.daily.length / 2).map((v) => v[k]),
          prev = total(s.daily.slice(0, s.daily.length / 2), k);
        const value = s.totals[k],
          delta = (value / prev - 1) * 100;
        const change = s.demo
          ? '<div class="change"><b class="' +
            (delta < 0 ? "down" : "up") +
            '">' +
            icon(delta < 0 ? "ArrowDownRight" : "ArrowUpRight", 15) +
            '<span class="srOnly">' +
            (delta < 0 ? "Down " : delta > 0 ? "Up " : "Unchanged ") +
            "</span>" +
            Math.abs(delta).toFixed(1) +
            "%</b> vs prior " +
            d.length +
            " days</div>"
          : '<div class="change">' +
            fmt(s.totals[k + "_count"]) +
            " of " +
            fmt(s.total) +
            " pages with data</div>";
        return (
          '<section class="panel metric m' +
          i +
          '"><div class="label">' +
          icon(
            (["MousePointerClick", "Eye", "Percent", "Flag"] as Icon[])[i],
            17,
          ) +
          (i === 3 ? "GA4 · " : "") +
          names[k] +
          ib("def:" + k, "Define " + names[k], "Info") +
          '</div><div class="value">' +
          val(k, value) +
          "</div>" +
          change +
          (d.length ? spark(d, i) : "") +
          "</section>"
        );
      })
      .join("") +
    "</div>"
  );
}
export function coverage(s: Summary) {
  return (
    '<section class="panel coverage"><div class="row"><h2>Source coverage</h2>' +
    ib("def:coverage", "Define coverage", "Info") +
    '</div><div class="coverageBody">' +
    sources
      .map((src, i) => {
        const count = s.counts[i],
          width = (100 * count) / s.total;
        return (
          '<div class="source">' +
          srcIcon(i) +
          '<div><div class="row"><strong>' +
          labels[src] +
          "</strong><span>" +
          fmt(count) +
          ' <span class="muted">/ ' +
          fmt(s.total) +
          '</span></span></div><div class="track"><div style="width:' +
          width +
          '%"></div></div></div></div>'
        );
      })
      .join("") +
    '</div><div class="coverageEnd row"><span>' +
    icon("Link2", 17) +
    fmt(s.matched) +
    " of " +
    fmt(s.total) +
    " matched</span>" +
    btn(
      "validation",
      "Validation " + icon("ArrowRight", 16),
      undefined,
      "link",
    ) +
    "</div></section>"
  );
}
const date = (n: number) =>
  new Date(Date.UTC(2026, 5, 1 + n)).toLocaleDateString("en-US", {
    month: "short",
    day: "numeric",
    timeZone: "UTC",
  });
export function chart(s: Summary, k: string) {
  if (!s.demo) {
    const max = s.leaders[0]?.clicks || 1;
    return (
      '<section class="panel trends"><div class="row"><h2>Top pages by clicks</h2>' +
      btn("pages", "All pages " + icon("ArrowRight", 15), undefined, "link") +
      "</div>" +
      (s.leaders
        .map(
          (p) =>
            '<button class="bar" data-do="page:' +
            p.id +
            '"><span>' +
            h(path(p)) +
            '</span><span class="track"><span style="width:' +
            (p.clicks / max) * 100 +
            '%"></span></span>' +
            fmt(p.clicks) +
            "</button>",
        )
        .join("") ||
        "<p>No valid click observations. Review the Search Console fields.</p>") +
      "</section>"
    );
  }
  const n = s.daily.length / 2,
    d = s.daily.slice(n).map((p) => p[k]),
    prev = s.daily.slice(0, n).map((p) => p[k]);
  const max = Math.max(...d, ...prev);
  const step = 10 ** Math.floor(Math.log10(max / 4));
  const ceiling = Math.ceil(max / (4 * step)) * 4 * step;
  const ticks = Array.from({ length: 5 }, (_, i) => ceiling * (1 - i / 4));
  const labels = Array.from({ length: 6 }, (_, i) => {
    const j = Math.round(((n - 1) * i) / 5);
    return (
      '<span style="left:' +
      (j * 100) / (n - 1) +
      '%">' +
      date(28 - n + j) +
      "</span>"
    );
  });
  return (
    '<section class="panel trends"><div class="row"><h2>Search performance</h2><div class="seg">' +
    ["clicks", "impressions"]
      .map(
        (x) =>
          '<button aria-pressed="' +
          (k === x) +
          '" data-do="trend:' +
          x +
          '">' +
          (x === "clicks" ? "Clicks" : "Impressions") +
          "</button>",
      )
      .join("") +
    "</div></div>" +
    '<div class="legend"><span>Current ' +
    n +
    " days</span><span>Previous " +
    n +
    " days</span>" +
    ib("series", "View daily data table", "Table2") +
    "</div>" +
    '<div class="plot"><div class="ticks">' +
    ticks.map((x) => "<span>" + fmt(x) + "</span>").join("") +
    '</div><div class="lines"><svg viewBox="0 0 660 176" preserveAspectRatio="none" role="img" aria-label="' +
    names[k] +
    ' by day compared with previous period. Use the daily data table for exact values."><defs><linearGradient id="fill" x2="0" y2="1"><stop stop-color="#1fb6d9" stop-opacity=".29"/><stop offset="1" stop-color="#1fb6d9" stop-opacity=".015"/></linearGradient></defs>' +
    ticks
      .map(
        (_, i) =>
          '<path d="M0 ' +
          i * 44 +
          'H660" stroke="var(--line)" stroke-dasharray="4 4"/>',
      )
      .join("") +
    '<path d="' +
    line(d, 660, 176, ceiling) +
    ' L660 176 H0Z" fill="url(#fill)"/><path d="' +
    line(prev, 660, 176, ceiling) +
    '" stroke="var(--prev)" fill="none" stroke-dasharray="6 5" stroke-width="2" vector-effect="non-scaling-stroke"/><path d="' +
    line(d, 660, 176, ceiling) +
    '" stroke="var(--chart)" stroke-width="3" vector-effect="non-scaling-stroke" fill="none"/></svg><div class="xlabels">' +
    labels.join("") +
    '</div><div hidden id="tip"></div></div></div></section>'
  );
}
export function dailyRows(s: Summary) {
  const n = s.daily.length / 2;
  return (
    '<div class="scroll" tabindex="0" role="region" aria-label="Daily performance"><table><thead><tr><th scope="col">Date</th>' +
    ["clicks", "impressions", "ctr", "key_events"]
      .map((k) => "<th>" + names[k] + "</th>")
      .join("") +
    "</tr></thead><tbody>" +
    s.daily
      .map(
        (d, i) =>
          "<tr><td>" +
          date(28 - 2 * n + i) +
          "</td>" +
          ["clicks", "impressions", "ctr", "key_events"]
            .map((k) => "<td>" + val(k, d[k]) + "</td>")
            .join("") +
          "</tr>",
      )
      .join("") +
    "</tbody></table></div>"
  );
}
export function tableView(items: Page[], view: string) {
  if (!items.length)
    return '<p class="empty">No matching rows. Check the filters or review source coverage.</p>';
  const opportunity = view === "opportunities",
    validation = view === "validation";
  const th =
    view === "business"
      ? [
          "Page",
          "Sessions",
          "Engagement",
          "Key events",
          "Events / 100",
          "Revenue",
          "Review",
        ]
      : validation
        ? [
            "Source",
            "Record",
            "URL",
            "Disposition",
            "Reason",
            "Matched sources",
          ]
        : opportunity
          ? [
              "Rank",
              "Page",
              "Opportunity",
              "Impressions",
              "CTR",
              "Est. clicks",
              "Points",
              "",
            ]
          : [
              "Page",
              "Impressions",
              "Clicks",
              "CTR",
              "Position",
              "Sessions",
              "Sources",
              "",
            ];
  return (
    '<div class="scroll" tabindex="0" role="region" aria-label="' +
    view +
    ' results"><table><thead><tr>' +
    th
      .map(
        (x) =>
          '<th scope="col">' +
          (x === "Est. clicks"
            ? x + ib("def:estimated", "Define estimated clicks", "Info")
            : x) +
          "</th>",
      )
      .join("") +
    "</tr></thead><tbody>" +
    items
      .map((p) => {
        if (validation)
          return (
            "<tr>" +
            [
              p.source,
              p.record,
              p.raw_url || "N/A",
              p.disposition,
              p.quality || p.reason || p.canonical_state || "Valid",
              p.membership || "None",
            ]
              .map((v) => '<td title="' + h(v) + '">' + h(v) + "</td>")
              .join("") +
            "</tr>"
          );
        if (view === "business")
          return (
            '<tr data-row="' +
            p.id +
            '"><td><button class="pageLink" data-do="page:' +
            p.id +
            '" title="' +
            h(p.url) +
            '">' +
            h(path(p)) +
            "</button></td><td>" +
            fmt(p.sessions) +
            "</td><td>" +
            pct(p.valid_engagement) +
            "</td><td>" +
            fmt(p.key_events, 2) +
            "</td><td>" +
            fmt(p.event_density, 2) +
            "</td><td>" +
            fmt(p.revenue, 2) +
            " " +
            (p.revenue != null ? h(p.currency || "unit unknown") : "") +
            "</td><td>" +
            (p.rate_conflict
              ? "Rate conflict"
              : p.event_density == null
                ? "Check inputs"
                : p.sessions < 100
                  ? "Small sample"
                  : p.event_density < p.target
                    ? "Below target"
                    : p.valid_engagement != null && p.valid_engagement < 0.5
                      ? "Engagement"
                      : "At target") +
            "</td></tr>"
          );
        const action = p.action;
        return (
          '<tr data-row="' +
          p.id +
          '">' +
          (opportunity
            ? "<td>" +
              (action.priority_rank ? "#" + action.priority_rank : "Review") +
              "</td>"
            : "") +
          '<td><button class="pageLink" title="' +
          h(p.url) +
          '" data-do="page:' +
          p.id +
          '">' +
          h(path(p)) +
          "</button></td>" +
          (opportunity
            ? '<td><span class="type ' +
              action.kind +
              '">' +
              icon(
                (
                  {
                    CTR: "MousePointerClick",
                    Content: "FileText",
                    Links: "Link2",
                    Technical: "ScanLine",
                    Ranking: "ChartLine",
                    Evidence: "TriangleAlert",
                    Outcomes: "Flag",
                  } as Record<string, Icon>
                )[action.kind],
                15,
              ) +
              h(action.title) +
              "</span></td>"
            : "") +
          "<td>" +
          fmt(p.impressions) +
          "</td>" +
          (opportunity ? "" : "<td>" + fmt(p.clicks) + "</td>") +
          "<td>" +
          pct(p.ctr) +
          "</td>" +
          (opportunity
            ? '<td class="gain">' +
              (action.kind === "CTR" ? "+" + fmt(p.missed_clicks, 1) : "N/A") +
              "</td><td>" +
              fmt(action.points, 2) +
              "</td>"
            : "<td>" +
              fmt(p.position, 1) +
              "</td><td>" +
              fmt(p.sessions) +
              "</td><td>" +
              p.membership.split("|").length +
              "/3</td>") +
          "<td>" +
          icon("ChevronRight", 16) +
          "</td></tr>"
        );
      })
      .join("") +
    "</tbody></table></div>"
  );
}
