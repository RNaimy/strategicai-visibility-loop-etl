from collections import defaultdict

from .adapters import read
from .domain import FIELDS, analytics, anchors, crawl, normalize, score, search


def run(cfg):
    site = cfg["site"]
    agg = cfg["aggregation"]
    s = cfg["scoring"]
    points = anchors(s["curve"])
    groups: dict = defaultdict(lambda: {src: [] for src in FIELDS})
    ledger = []
    sources = {}
    for src, path in cfg["inputs"].items():
        rows, mapping, headers = read(path, src)
        sources[src] = {
            "mapping": mapping,
            "columns": headers,
            "rows": len(rows),
            "unmapped": [h for h in headers if h not in mapping.values()],
        }
        for n, row in rows:
            raw = row["url"] if row else ""
            entry: dict = {
                "source": src,
                "record": n,
                "raw_url": raw,
                "url": "",
                "disposition": "rejected",
                "reason": "",
                "membership": "",
                "canonical": "",
                "canonical_state": "",
            }
            ledger.append(entry)
            if row is None:
                entry["reason"] = "column count mismatch"
                continue
            try:
                url = normalize(raw, site)
            except ValueError:
                entry["raw_url"] = "[withheld]"
                entry["reason"] = "invalid URL, sensitive query or missing origin"
                continue
            entry.update(url=url, disposition="accepted")
            if row.get("canonical"):
                entry["canonical"] = row["canonical"]
                try:
                    entry["canonical_state"] = (
                        "same"
                        if normalize(row["canonical"], site) == url
                        else "different"
                    )
                except ValueError:
                    entry["canonical_state"] = "unresolved"
                    entry["canonical"] = row["canonical"] = "[withheld]"
            groups[url][src].append((row, entry))
    pages = []
    for url, by_source in sorted(groups.items()):
        membership = "|".join(k for k, v in by_source.items() if v)
        page = {"url": url, "membership": membership}
        usable = {}
        for src, items in by_source.items():
            rows = [r for r, _ in items]
            many = len(rows) > 1
            collision = len({r["url"] for r in rows}) > 1
            repeated = many and len({r["_record"] for r in rows}) < len(rows)
            conflict = many and (
                collision or repeated or not agg.get(src + "_disjoint", False)
            )
            page[src + "_present"] = bool(rows)
            page[src + "_rows"] = len(rows)
            page[src + "_conflict"] = conflict
            for _, entry in items:
                entry["membership"] = membership
                if many:
                    entry["reason"] = (
                        "normalization collision"
                        if collision
                        else "duplicate record"
                        if repeated
                        else "repeated URL"
                    )
                    entry["disposition"] = "held" if conflict else "aggregated"
            usable[src] = [] if conflict else rows
        page["canonical_state"] = (
            by_source["screaming_frog"][0][1]["canonical_state"]
            if usable["screaming_frog"]
            else ""
        )
        page.update(crawl(usable["screaming_frog"]))
        page.update(search(usable["gsc"]))
        page.update(analytics(usable["ga4"], agg["ga4_disjoint"], agg["currency"]))
        for src in FIELDS:
            if page[src + "_conflict"]:
                for k in FIELDS[src]:
                    if k + "_state" in page:
                        page[k + "_state"] = "conflict"
                if src == "screaming_frog":
                    page["schema_status"] = "not_evaluated"
                if src == "ga4":
                    page["reported_engagement_rate_state"] = "conflict"
                if src == "gsc":
                    page["reported_ctr_state"] = "conflict"
        for src, period in cfg["periods"].items():
            page[src + "_period"] = period or "unknown"
        gsc_period, ga_period = page["gsc_period"], page["ga4_period"]
        page["period_alignment"] = (
            "unknown"
            if "unknown" in (gsc_period, ga_period)
            else ("same" if gsc_period == ga_period else "different")
        )
        page["currency"] = agg["currency"]
        page["ga4_dimension"] = sources["ga4"]["mapping"]["url"]
        page.update(
            score(
                page, s, points, s["enable"] and (cfg["demo"] or s["allow_custom_data"])
            )
        )
        for key in ("ctr", "engagement_rate"):
            page[key + "_pct"] = (
                None if page[key] is None else round(page[key] * 100, 8)
            )
        pages.append(page)
    ranked = sorted(
        (p for p in pages if (p["priority_score"] or 0) > 0),
        key=lambda p: (-p["priority_score"], p["url"]),
    )
    for i, p in enumerate(ranked, 1):
        p["priority_rank"] = i
    total = sum(p["clicks"] or 0 for p in pages)
    complete = not any(
        e["source"] == "gsc" and e["disposition"] in ("held", "rejected")
        for e in ledger
    ) and all(p["clicks"] is not None for p in pages if p["gsc_present"])
    for p in pages:
        p["click_share"] = (
            p["clicks"] / total
            if complete and total and p["clicks"] is not None
            else None
        )
    tables = {"merged_visibility.csv": pages, "reconciliation.csv": ledger}
    if cfg["output"]["write_slices"]:
        tables.update(
            {
                "anomaly_ctr_underperf.csv": ranked,
                "ctr_debug.csv": [p for p in pages if p["score_reason"] == "eligible"],
                "schema_gaps.csv": [p for p in pages if p["schema_status"] == "absent"],
            }
        )
    return tables, sources
