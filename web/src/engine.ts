import schema from "../../contracts/visibility-1.1.json" with { type: "json" };
export { schema };
export type Source = keyof typeof schema.fields;
export const sources = Object.keys(schema.fields) as Source[];
export type Settings = {
  channel?: string;
  dimension?: string;
  confirmed?: boolean;
  asOf?: string;
  efforts?: Record<string, number>;
  weights?: typeof import("./decision.ts").weights;
  target?: number;
  site: {
    base_url: string | null;
    strip_trailing_slash: boolean;
    force_https: boolean;
    strip_tracking: boolean;
  };
  periods: { gsc: string | null; ga4: string | null };
  scoring: Omit<typeof schema.defaults.scoring, "relevance" | "curve"> & {
    relevance: Record<string, number>;
    curve: Record<string, number>;
  };
  aggregation: {
    gsc_disjoint: boolean;
    ga4_disjoint: boolean;
    currency: string | null;
  };
};
export type Raw = Record<string, string>;
export type Mapping = Record<string, number>;
export type Input = { header: string[]; map: Mapping; rows: string[][] };
export type Inputs = Record<Source, Input>;
export type Page = Record<string, any>;
type Entry = {
  quality?: string;
  source: Source;
  record: number;
  raw_url: string;
  url: string;
  disposition: string;
  reason: string;
  membership: string;
  canonical: string;
  canonical_state: string;
};
type Member = { row: Raw; entry: Entry; index: number };
const slug = (s: string) => s.toLowerCase().replace(/[^a-z0-9]/g, "");
export function mapping(src: Source, header: string[]) {
  const map: Mapping = {};
  for (const k of ["url", ...schema.fields[src]]) {
    const opts = [
      k,
      ...((schema.aliases as Record<string, string[]>)[k] || []),
    ].map(slug);
    const matches = header.flatMap((h, i) =>
      opts.includes(slug(h)) ? [i] : [],
    );
    if (matches.length === 1) map[k] = matches[0];
  }
  return map;
}
export function normalize(raw: string, site: Settings["site"]): string | null {
  let u = raw.trim();
  if (!u || /[\s\\\x00-\x1f\x7f]|%(?![a-f\d]{2})|#(?:!|\/)/i.test(u))
    return null;
  if (u.startsWith("/")) {
    if (!site.base_url || u.startsWith("///")) return null;
    u = u.startsWith("//")
      ? site.base_url.split(":")[0] + ":" + u
      : site.base_url.replace(/\/$/, "") + u;
  }
  const m = /^(https?):\/\/([^/?#]+)([^?#]*)(?:\?([^#]*))?/i.exec(u);
  if (!m) return null;
  const [, proto, host, original, q = ""] = m;
  if (host.includes("@") || host.endsWith(":")) return null;
  try {
    const parsed = new URL(u);
    if (parsed.port === "0" || !parsed.hostname) return null;
    if (
      !host.startsWith("[") &&
      host
        .split(":")[0]
        .split(".")
        .some((l) => !/^(?!-)[\p{L}\p{N}_-]{1,63}(?<!-)$/u.test(l))
    )
      return null;
  } catch {
    return null;
  }
  let path = original || "/";
  if (site.strip_trailing_slash && path.length > 1)
    path = path.replace(/\/$/, "");
  const parts = [];
  for (const token of q.split("&")) {
    let key: string;
    try {
      key = decodeURIComponent(token.split("=")[0]).toLowerCase();
    } catch {
      return null;
    }
    if (
      /^(token|access_token|api_key|apikey|password|secret|signature|auth|sessionid|code_verifier)$/.test(
        key,
      )
    )
      return null;
    if (!site.strip_tracking || !key.startsWith("utm_")) parts.push(token);
  }
  const query = parts.join("&");
  return (
    (site.force_https ? "https" : proto.toLowerCase()) +
    "://" +
    host.toLowerCase() +
    path +
    (query ? "?" + query : "")
  );
}
export function anchors(curve: Record<string, number>) {
  const points: number[] = [0];
  for (const [k, val] of Object.entries(curve)) {
    const [a, b = a] = k.split("-").map(Number);
    if (
      !/^[1-9]\d{0,3}(-[1-9]\d{0,3})?$/.test(k) ||
      !Number.isFinite(val) ||
      val < 0 ||
      val > 1 ||
      b < a
    )
      throw Error("Invalid CTR anchor");
    for (let n = a; n <= b; n++) {
      if (points[n] !== undefined) throw Error("Overlapping CTR anchors");
      points[n] = val;
    }
  }
  if (points.length < 2 || Object.keys(points).length !== points.length)
    throw Error("Incomplete CTR curve");
  return points;
}
export function expected(p: number, points: number[]) {
  if (!(p >= 1 && p <= points.length - 1)) return null;
  const n = Math.floor(p);
  return points[n] + (points[Math.ceil(p)] - points[n]) * (p - n);
}
const count = new Set([
  "clicks",
  "impressions",
  "users",
  "total_users",
  "active_users",
  "sessions",
  "engaged_sessions",
  "click_depth",
  "inlinks",
  "word_count",
  "status_code",
]);
export function metric(row: Raw, key: string): [number | null, string] {
  if (!(key in row)) return [null, "unavailable"];
  let s = row[key].trim();
  if (!s) return [null, "missing"];
  const rate = key === "ctr" || key === "engagement_rate",
    percent = rate && s.endsWith("%");
  if (percent) s = s.slice(0, -1).trim().replaceAll(",", ".");
  if (!rate && /^\d{1,3}(,\d{3})+(\.\d+)?$/.test(s)) s = s.replaceAll(",", "");
  const n = Number(s) / (percent ? 100 : 1);
  if (
    !/^-?\d+(\.\d+)?$/.test(s) ||
    !Number.isFinite(n) ||
    Math.abs(n) > Number.MAX_SAFE_INTEGER ||
    (n < 0 && key !== "revenue") ||
    (rate && n > 1) ||
    (key === "position" && n < 1) ||
    (count.has(key) && !Number.isInteger(n)) ||
    (key === "status_code" && (n < 100 || n > 599))
  )
    return [null, "invalid"];
  return [n, "observed"];
}
function stats(rows: Raw[], keys: string[]) {
  const out: Page = {},
    data: Record<string, (number | null)[]> = {};
  for (const k of keys) {
    const cells = rows.map((r) => metric(r, k));
    data[k] = cells.map((c) => c[0]);
    out[k] = rows.length === 1 ? cells[0][0] : null;
    out[k + "_state"] = !rows.length
      ? "source_absent"
      : ["invalid", "missing", "unavailable"].find((s) =>
          cells.some((c) => c[1] === s),
        ) || "observed";
  }
  return { out, data };
}
const sum = (xs: (number | null)[]) =>
  xs.reduce<number>((a, b) => a + (b ?? 0), 0);
function rateFields(out: Page, k: string, n: number) {
  out["reported_" + k] = out[k];
  out["reported_" + k + "_state"] = n > 1 ? "unavailable" : out[k + "_state"];
  out[k] = null;
  out[k + "_state"] = n ? "unavailable" : "source_absent";
}
export function search(rows: Raw[]) {
  const { out, data: d } = stats(rows, schema.fields.gsc);
  rateFields(out, "ctr", rows.length);
  for (const k of ["clicks", "impressions"])
    if (out[k + "_state"] === "observed") out[k] = sum(d[k]);
  let numerator = 0,
    weight = 0,
    invalid = false;
  out.ctr_conflict = false;
  rows.forEach((r, i) => {
    const w = d.impressions[i],
      p = d.position[i],
      c = d.clicks[i],
      rate = d.ctr[i];
    if (w && p != null) {
      weight += w;
      numerator += p * w;
    }
    if (c != null && w != null && c > w) invalid = true;
    if (
      metric(r, "ctr")[1] === "invalid" ||
      (rate != null &&
        c != null &&
        w &&
        Math.abs(rate - c / w) > 0.0001 + 1e-12)
    )
      out.ctr_conflict = true;
  });
  out.position_weight = weight;
  out.position = weight ? numerator / weight : null;
  if (
    weight &&
    (out.impressions !== weight || out.position_state !== "observed")
  )
    out.position_state = "partial";
  else if (!weight && out.position_state === "observed")
    out.position_state = "unavailable";
  if (invalid) out.ctr_state = "invalid";
  else if (out.impressions && out.clicks != null) {
    out.ctr = out.clicks / out.impressions;
    out.ctr_state = "derived";
  }
  return out;
}
export function analytics(
  rows: Raw[],
  disjoint = false,
  currency: string | null = null,
) {
  const { out, data: d } = stats(rows, schema.fields.ga4);
  rateFields(out, "engagement_rate", rows.length);
  if (rows.length > 1)
    for (const k of schema.fields.ga4) {
      if (out[k + "_state"] !== "observed") continue;
      if (
        disjoint &&
        [
          "sessions",
          "engaged_sessions",
          "conversions",
          "key_events",
          "revenue",
        ].includes(k) &&
        (k !== "revenue" || currency)
      )
        out[k] = sum(d[k]);
      else if (
        disjoint &&
        ["avg_session_duration", "engagement_per_session"].includes(k) &&
        out.sessions
      )
        out[k] = sum(d[k].map((v, i) => v! * d.sessions[i]!)) / out.sessions;
      else out[k + "_state"] = "unavailable";
    }
  if (
    d.engaged_sessions.some(
      (e, i) => e != null && d.sessions[i] != null && e > d.sessions[i]!,
    )
  )
    out.engagement_rate_state = "invalid";
  else if (out.sessions && out.engaged_sessions != null) {
    out.engagement_rate = out.engaged_sessions / out.sessions;
    out.engagement_rate_state = "derived";
  }
  return out;
}
export function crawl(rows: Raw[]) {
  const row = rows[0] || {},
    out: Page = {};
  for (const k of schema.fields.screaming_frog) out[k] = row[k] ?? null;
  for (const k of ["status_code", "click_depth", "word_count", "inlinks"])
    [out[k], out[k + "_state"]] = rows.length
      ? metric(row, k)
      : [null, "source_absent"];
  let s = row.schema_status?.trim().toLowerCase().replaceAll(" ", "_"),
    types = row.schema_types?.trim();
  if (!("schema_status" in row || "schema_types" in row))
    s = "source_unavailable";
  else if (!s) s = types ? "present" : "not_evaluated";
  else if (
    (types && s === "absent") ||
    ![
      "present",
      "absent",
      "invalid",
      "not_evaluated",
      "source_unavailable",
    ].includes(s)
  )
    s = "not_evaluated";
  out.schema_status = s;
  return out;
}
export function score(
  p: Page,
  s: Settings["scoring"],
  points: number[],
  enabled: boolean,
) {
  const reason = !enabled
    ? "disabled"
    : p.screaming_frog_conflict ||
        ["different", "unresolved"].includes(p.canonical_state)
      ? "review page identity"
      : p.gsc_conflict
        ? "ambiguous rows"
        : p.ctr_conflict
          ? "review reported CTR"
          : p.ctr_state !== "derived" || p.position_state !== "observed"
            ? "incomplete or invalid evidence"
            : p.impressions < s.min_impressions
              ? "low impressions"
              : p.position < s.min_position || p.position > s.max_position
                ? "position outside scope"
                : "eligible";
  const base = reason === "eligible" ? expected(p.position, points) : null;
  const delta =
    base === null
      ? null
      : Math.max(
          0,
          Number(((base - s.margin) * p.impressions - p.clicks).toFixed(9)),
        );
  const weight = s.relevance[p.url] ?? 1;
  return {
    score_reason: reason,
    expected_ctr: base,
    estimated_incremental_clicks: delta,
    missed_clicks: delta,
    priority_score: delta === null ? null : delta * weight,
    priority_rank: null,
    business_relevance: weight,
    benchmark: s.benchmark,
    margin: s.margin,
    confidence: delta === null ? "insufficient" : "assumption dependent",
  };
}
export function reconcile(inputs: Inputs, cfg: Settings, demo = false) {
  const points = anchors(cfg.scoring.curve);
  const groups = new Map<string, Record<Source, Member[]>>(),
    ledger: Entry[] = [];
  for (const src of sources) {
    const { header, map, rows } = inputs[src];
    const ids = Object.values(map);
    if (
      map.url == null ||
      ids.length < 2 ||
      new Set(ids).size !== ids.length ||
      ids.some((i) => !Number.isInteger(i) || !header[i])
    )
      throw Error(
        "Select one URL and at least one distinct field for " + src + ".",
      );
    const cols = Object.entries(map);
    rows.forEach((cells, index) => {
      const raw = cells.length === header.length ? cells[map.url] : "";
      const entry: Entry = {
        source: src,
        record: index + 1,
        raw_url: raw,
        url: "",
        disposition: "rejected",
        reason: "",
        membership: "",
        canonical: "",
        canonical_state: "",
      };
      ledger.push(entry);
      if (cells.length !== header.length) {
        entry.reason = "column count mismatch";
        return;
      }
      const url = normalize(raw, cfg.site);
      if (!url) {
        entry.reason = "invalid URL, sensitive query or missing origin";
        entry.raw_url = "[withheld]";
        return;
      }
      entry.url = url;
      entry.disposition = "accepted";
      const row: Raw = {};
      for (const [k, i] of cols) row[k] = cells[i];
      if (row.canonical) {
        const target = normalize(row.canonical, cfg.site);
        entry.canonical_state = target
          ? target === url
            ? "same"
            : "different"
          : "unresolved";
        entry.canonical = row.canonical = target ? row.canonical : "[withheld]";
      }
      if (groups.size >= 100000 && !groups.has(url))
        throw Error(
          "Over 100,000 distinct URLs. Split the files into matching groups and retry.",
        );
      if (!groups.has(url))
        groups.set(url, { screaming_frog: [], ga4: [], gsc: [] });
      groups.get(url)![src].push({ row, entry, index });
    });
  }
  const pages: Page[] = [];
  const ag = cfg.aggregation;
  for (const url of [...groups.keys()].sort()) {
    const group = groups.get(url)!,
      membership = sources.filter((k) => group[k].length).join("|");
    groups.delete(url);
    const p: Page = { url, membership },
      usable: Record<Source, Raw[]> = { screaming_frog: [], ga4: [], gsc: [] };
    for (const src of sources) {
      const items = group[src],
        many = items.length > 1;
      const collision =
        many && items.some((i) => i.row.url !== items[0].row.url);
      const dup =
        many &&
        new Set(items.map((i) => JSON.stringify(inputs[src].rows[i.index])))
          .size < items.length;
      const conflict =
        many &&
        (collision ||
          dup ||
          src === "screaming_frog" ||
          !ag[src === "gsc" ? "gsc_disjoint" : "ga4_disjoint"]);
      p[src + "_present"] = !!items.length;
      p[src + "_rows"] = items.length;
      p[src + "_conflict"] = conflict;
      for (const { row, entry } of items) {
        entry.membership = membership;
        if (many) {
          entry.reason = collision
            ? "normalization collision"
            : dup
              ? "duplicate record"
              : "repeated URL";
          entry.disposition = conflict ? "held" : "aggregated";
        }
        if (!conflict) usable[src].push(row);
      }
    }
    p.canonical_state = usable.screaming_frog.length
      ? group.screaming_frog[0].entry.canonical_state
      : "";
    Object.assign(
      p,
      crawl(usable.screaming_frog),
      search(usable.gsc),
      analytics(usable.ga4, ag.ga4_disjoint, ag.currency),
    );
    for (const src of sources)
      if (p[src + "_conflict"]) {
        for (const k of schema.fields[src])
          if (k + "_state" in p) p[k + "_state"] = "conflict";
        if (src === "screaming_frog") p.schema_status = "not_evaluated";
        else
          p[
            src === "ga4"
              ? "reported_engagement_rate_state"
              : "reported_ctr_state"
          ] = "conflict";
      }
    p.gsc_period = cfg.periods.gsc || "unknown";
    p.ga4_period = cfg.periods.ga4 || "unknown";
    p.period_alignment =
      !cfg.periods.gsc || !cfg.periods.ga4
        ? "unknown"
        : p.gsc_period === p.ga4_period
          ? "same"
          : "different";
    p.currency = ag.currency;
    p.ga4_dimension = inputs.ga4.header[inputs.ga4.map.url];
    Object.assign(
      p,
      score(
        p,
        cfg.scoring,
        points,
        cfg.scoring.enable && (demo || cfg.scoring.allow_custom_data),
      ),
    );
    for (const key of ["ctr", "engagement_rate"])
      p[key + "_pct"] =
        p[key] == null ? null : Number((100 * p[key]).toFixed(8));
    pages.push({ ...p });
  }
  const ranked = pages
    .filter((p) => p.priority_score > 0)
    .sort(
      (a, b) => b.priority_score - a.priority_score || (a.url < b.url ? -1 : 1),
    );
  ranked.forEach((p, i) => (p.priority_rank = i + 1));
  const complete =
    !ledger.some(
      (e) => e.source === "gsc" && ["held", "rejected"].includes(e.disposition),
    ) && !pages.some((p) => p.gsc_present && p.clicks == null);
  const total = sum(pages.map((p) => p.clicks));
  for (const p of pages)
    p.click_share =
      complete && total && p.clicks != null ? p.clicks / total : null;
  return { pages, ledger, ranked };
}
