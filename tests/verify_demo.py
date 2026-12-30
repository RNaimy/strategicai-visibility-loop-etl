"""Independent V1.1 example oracle using Decimal and the original input columns."""

import csv
import json
from decimal import Decimal as D
from pathlib import Path


def load(file, key):
    with Path(file).open(newline="", encoding="utf-8") as stream:
        rows = list(csv.DictReader(stream))
    index = {r[key]: r for r in rows}
    assert len(index) == len(rows) == 20
    return index


def verify():
    if not __debug__:
        raise RuntimeError("run the verifier without -O")
    results = load("merged/merged_visibility.csv", "url")
    gsc = load("data_demo/gsc_export.csv", "Top pages")
    ga = load("data_demo/ga4_export.csv", "url")
    frog = load("data_demo/screaming_frog_export.csv", "Address")
    assert results.keys() == gsc.keys() == ga.keys() == frog.keys()
    manifest = json.loads(Path("merged/manifest.json").read_text())
    assert manifest["demo"] and manifest["dispositions"] == {"accepted": 60}
    total = D(0)
    for url, r in results.items():
        assert r["run_id"] == manifest["run_id"]
        assert r["schema_status"] == "source_unavailable"
        assert r["title"] == frog[url]["Title 1"]
        for key in (
            "sessions",
            "engaged_sessions",
            "users",
            "conversions",
            "avg_engagement_time",
        ):
            assert D(r[key]) == D(ga[url][key])
        p = D(gsc[url]["Position"])
        impressions = D(gsc[url]["Impressions"])
        clicks = D(gsc[url]["Clicks"])
        assert abs(D(r["ctr"]) - clicks / impressions) < D("1e-12")
        assert D(r["position"]) == p
        assert 2 <= p <= 6
        if p < 3:
            rate = D(".20") - (p - 2) * D(".05")
        elif p < 4:
            rate = D(".15") - (p - 3) * D(".055")
        elif p <= 5:
            rate = D(".095")
        else:
            rate = D(".095") - (p - 5) * D(".035")
        delta = max(D(0), impressions * (rate - D(".002")) - clicks)
        assert delta == D(r["estimated_incremental_clicks"])
        total += delta
    assert total == D("16723.4")
    print(
        "Verified 20 fictional pages and 60 accepted records. Scenario sum 16,723.4 clicks."
    )


if __name__ == "__main__":
    verify()
