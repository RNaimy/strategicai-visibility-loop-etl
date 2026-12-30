import { limits, screenSheet } from "./limits.ts";
import {
  analyzeGeo,
  empty,
  sample,
  rules,
  readRows,
  validate,
  csv,
  type Kind,
} from "./geo.ts";
let geo = empty(),
  independent = false,
  geoDemo = true;
import readBook from "read-excel-file/universal-single-thread";
import { unzipSync, strFromU8 } from "fflate";
import {
  sources,
  type Source,
  type Inputs,
  type Page,
  type Settings,
  normalize,
} from "./engine.ts";
import {
  download,
  fictional,
  project,
  parseCSV,
  table,
  type Project,
} from "./project.ts";
let db: Project,
  active: Inputs,
  draft: Partial<Inputs> = {},
  dates: Page[] = [];
async function read(file: File, small: boolean) {
  const cap = limits(small);
  if (
    !file.size ||
    file.size > cap.bytes ||
    (small && !/\.csv$/i.test(file.name))
  )
    throw Error("Choose a nonempty file. " + cap.guide);
  if (/\.csv$/i.test(file.name))
    return parseCSV(
      new TextDecoder("utf-8", { fatal: true }).decode(
        await file.arrayBuffer(),
      ),
      small,
    );
  if (!/\.xlsx$/i.test(file.name)) throw Error("Choose CSV or XLSX.");
  const buf = new Uint8Array(await file.arrayBuffer());
  let size = 0,
    count = 0;
  const files = unzipSync(buf, {
    filter: (e) => {
      if ((size += e.originalSize) > 20000000 || ++count > 1500)
        throw Error("Workbook too large. Export CSV instead.");
      return e.name.startsWith("xl/worksheets/") && e.name.endsWith(".xml");
    },
  });
  if (Object.keys(files).length !== 1) throw Error("Use one worksheet.");
  const xml = strFromU8(Object.values(files)[0]);
  if (/<(?:\w+:)?f[\s/>]/.test(xml))
    throw Error("Replace Excel formulas with values.");
  if (/<!DOCTYPE/i.test(xml)) throw Error("Unsupported workbook.");
  screenSheet(xml);
  const sheets = await readBook(buf);
  return sheets[0].data.map((r) => r.map((v) => String(v ?? "")));
}
function list(m: Page) {
  const { pages, ledger, plan } = db;
  const arr: Page[] =
    m.view === "validation"
      ? ledger
      : m.view === "opportunities"
        ? plan
        : pages;
  const q = m.q.toLowerCase();
  const matches = arr.filter((row) => {
    const p = m.view === "opportunities" ? pages[row.id] : row;
    if (
      q &&
      ![p.url, p.title, row.title, row.reason].some((x) =>
        x?.toLowerCase().includes(q),
      )
    )
      return false;
    if (!m.filter) return true;
    if (m.view === "validation")
      return m.filter === "quality"
        ? !!row.quality
        : m.filter === "unmatched"
          ? !!row.url && row.membership.split("|").length < 3
          : row.disposition === m.filter;
    if (m.view === "business")
      return m.filter === "weak"
        ? p.sessions >= 100 &&
            p.event_density != null &&
            p.event_density < p.target
        : m.filter === "engagement"
          ? p.sessions >= 100 &&
            p.valid_engagement != null &&
            p.valid_engagement < 0.5
          : p.rate_conflict || p.event_density == null;
    return m.view === "pages"
      ? p.kinds.includes(m.filter)
      : row.kind === m.filter;
  });
  if (m.sort)
    matches.sort((a, b) => {
      const get = (r: Page) =>
        m.view === "opportunities" ? pages[r.id][m.sort] : r[m.sort];
      return (get(b) ?? -Infinity) - (get(a) ?? -Infinity);
    });
  return {
    type: "list",
    total: matches.length,
    items: matches
      .slice(m.offset, m.offset + 12)
      .map((r) =>
        m.view === "opportunities" ? { ...pages[r.id], action: r } : r,
      ),
  };
}
function analyze(inputs: Inputs, cfg: Settings, daily: Page[]) {
  if (
    cfg.site.base_url &&
    (!/^https?:\/\/[^/?#]+\/?$/i.test(cfg.site.base_url) ||
      !normalize(cfg.site.base_url, cfg.site))
  )
    throw Error("Enter an origin such as https://example.com.");
  for (const k of sources)
    if (!inputs[k]) throw Error("Choose all three files.");
  const next = project(inputs, cfg, daily, (message) =>
    self.postMessage({ type: "progress", message }),
  );
  if (!next.pages.length)
    throw Error("No valid pages. Check the URL mappings and origin.");
  if (inputs === draft) {
    geo = empty();
    geoDemo = false;
    independent = false;
  }
  if (daily.length && geoDemo && !geo.observations.length)
    geo = sample(cfg.site);
  db = next;
  active = inputs;
  dates = daily;
  if (inputs === draft) draft = {};
  return { type: "summary", summary: db.summary };
}
async function respond(m: Page) {
  switch (m.type) {
    case "geo": {
      const k = m.kind as Kind,
        site = independent
          ? { ...db.summary.cfg.site, base_url: null }
          : db.summary.cfg.site;
      if (m.action === "blank") {
        geo = empty();
        geoDemo = false;
        independent = db.summary.demo;
      }
      if (m.action === "restore" && db.summary.demo) {
        geo = sample(site);
        geoDemo = true;
        independent = false;
      }
      if (m.action === "save")
        return {
          type: "download",
          kind: k,
          fiction: geoDemo,
          file: new Blob(["\uFEFF", csv(k, m.template ? [] : geo[k])], {
            type: "text/csv",
          }),
        };
      if (m.action === "rules") geo.rules = rules(m.value);
      if (m.action === "manual" || m.action === "import") {
        if (geoDemo)
          throw Error("Start a blank project before entering your own data.");
        if (m.file && m.file.size > 2000000)
          throw Error("AI CSV files must be at most 2 MB.");
        const rows = m.file
          ? readRows(
              k,
              new TextDecoder("utf-8", { fatal: true }).decode(
                await m.file.arrayBuffer(),
              ),
            )
          : [...geo[k], m.row];
        const result = validate(k, rows, site);
        geo[k] = result.rows;
        geo.duplicates = result.duplicates;
      }
      return {
        type: "geo",
        data: {
          ...analyzeGeo(
            geo,
            db.pages,
            m.window,
            m.range,
            independent,
            m.offset,
            m.search,
          ),
          demo: geoDemo,
          independent,
          counts: {
            observations: geo.observations.length,
            diagnostics: geo.diagnostics.length,
            referrals: geo.referrals.length,
          },
        },
      };
    }
    case "demo": {
      const d = fictional(m.days);
      return analyze(d.inputs, d.cfg, d.daily);
    }
    case "preview": {
      const k: Source = m.src;
      delete draft[k];
      self.postMessage({
        type: "progress",
        message: "Reading " + k + " on this device",
      });
      const input = table(k, await read(m.file, m.constrained), m.constrained);
      draft[k] = input;
      return {
        type: "preview",
        src: k,
        preview: {
          header: input.header,
          map: input.map,
          name: m.file.name,
          count: input.rows.length,
          rows: input.rows
            .slice(0, 3)
            .map((row) =>
              row.map((cell) =>
                cell.length > 180 ? cell.slice(0, 180) + "…" : cell,
              ),
            ),
        },
      };
    }
    case "apply": {
      for (const k of sources) if (draft[k]) draft[k]!.map = m.maps[k];
      return analyze(draft as Inputs, m.cfg, []);
    }
    case "clear":
      draft = {};
      return { type: "cleared" };
    case "score": {
      const cfg = structuredClone(db.summary.cfg);
      cfg.weights = m.weights;
      cfg.target = m.target;
      cfg.asOf = m.asOf;
      if (m.id != null) {
        cfg.efforts ??= {};
        cfg.efforts[db.pages[m.id].url] = m.effort;
      }
      cfg.scoring.enable = m.enabled;
      cfg.scoring.allow_custom_data = m.enabled;
      cfg.scoring.margin = m.margin;
      if (m.id != null) cfg.scoring.relevance[db.pages[m.id].url] = m.weight;
      return analyze(active, cfg, dates);
    }
    case "list":
      return list(m);
    case "page": {
      const p = db.pages[m.id];
      return {
        type: "page",
        page: p,
        findings: db.plan.filter((a) => a.id === p.id),
        records: db.ledger.filter((r) => r.url === p.url).slice(0, 50),
      };
    }
    case "export":
      return {
        type: "download",
        kind: m.kind,
        file: download(db, m.kind, m.full),
      };
  }
}
let queue = Promise.resolve();
self.onmessage = ({ data }) => {
  queue = queue.then(async () => {
    try {
      const r = await respond(data);
      self.postMessage({ ...r, operation: data.type, request: data.request });
    } catch (e) {
      self.postMessage({
        type: "error",
        request: data.request,
        src: data.src,
        message:
          e instanceof Error
            ? e.message.slice(0, 240)
            : "Check file format and mapping.",
      });
    }
  });
};
