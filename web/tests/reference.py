"""Run the unmodified Python reference on the shared fixtures in isolation."""

import csv
import json
import os
import sys
import tempfile
from pathlib import Path

root = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(root))
os.chdir(root)
from visibility.adapters import ALIASES  # noqa: E402
from visibility.config import read_config  # noqa: E402
from visibility.domain import FIELDS  # noqa: E402
from visibility.pipeline import run  # noqa: E402

schema = json.loads(Path("contracts/visibility-1.1.json").read_text())
assert schema["aliases"] == ALIASES and schema["fields"] == {
    k: list(v) for k, v in FIELDS.items()
}
cfg = read_config()
assert schema["defaults"] == {k: cfg[k] for k in schema["defaults"]}
fixtures = json.loads(Path("contracts/cases-1.1.json").read_text())
assert fixtures["version"] == schema["version"]
files = {k: list(csv.reader(p.open())) for k, p in cfg["inputs"].items()}


def result(name, files, want):
    tables, _ = run(cfg)
    pages = tables["merged_visibility.csv"]
    assert set(pages[0]) == set(schema["page"])
    return {
        "name": name,
        "files": files,
        "want": want,
        "cfg": {k: cfg[k] for k in schema["defaults"]},
        "demo": cfg["demo"],
        "pages": pages,
        "ledger": tables["reconciliation.csv"],
    }


print(json.dumps(result("RC1 demo", files, {})))
cfg["site"]["base_url"] = "https://shop.test"
cfg["scoring"].update(allow_custom_data=True, relevance={"https://shop.test/a": 2})
cfg["aggregation"].update(gsc_disjoint=True, ga4_disjoint=True)
cfg["demo"] = False
headers = {
    "screaming_frog": ["Address", "Status Code", "Canonical", "Schema status"],
    "ga4": [
        "Landing page",
        "Sessions",
        "Engaged sessions",
        "Users",
        "Average engagement time per session",
        "Key events",
    ],
    "gsc": ["Top pages", "Clicks", "Impressions", "Position", "CTR"],
}
defaults = {
    "screaming_frog": [["/a", "200", "", ""]],
    "ga4": [["/a", "100", "70", "60", "28", "1"]],
    "gsc": [["/a", "2", "100", "4", "2%"]],
}
with tempfile.TemporaryDirectory() as folder:
    for case in fixtures["cases"]:
        files = {k: [headers[k], *case.get(k, defaults[k])] for k in headers}
        if case.get("revenue_case"):
            files["ga4"][0] = [*headers["ga4"], "Total revenue"]
            cfg["aggregation"]["currency"] = case.get("currency")
        for k, rows in files.items():
            path = Path(folder) / (k + ".csv")
            with path.open("w", newline="") as stream:
                csv.writer(stream).writerows(rows)
            cfg["inputs"][k] = path
        print(json.dumps(result(case["name"], files, case["want"])))

# Independent oracle for the browser decision extension. RC1 stays unchanged.
spec = json.loads(Path("contracts/decision-1.0.json").read_text())
assert spec["version"] == "1.0"
scores = []
rates = []
for case in spec["priority"]:
    clicks, severity, relevance, complete, days, effort, *custom = case["input"]
    w = (
        custom[0]
        if custom
        else dict.fromkeys(
            ["traffic", "severity", "freshness", "effort", "evidence"], 1
        )
    )
    base = 10 + min(clicks, 60) * w["traffic"] + severity * w["severity"] * 10
    quality = 1 - (1 - complete) * w["evidence"] / 2
    recency = 1 - min(days or 0, 180) * w["freshness"] / 720
    scores.append(base * quality * recency * relevance / (1 + effort * w["effort"] / 2))
for case in spec["business"]:
    sessions, engaged, events, confirmed, reported = case["input"]
    eligible = confirmed and sessions
    density = events * 100 / sessions if eligible and events is not None else None
    engagement = (
        engaged / sessions
        if eligible and engaged is not None and engaged <= sessions
        else None
    )
    if (
        reported is not None
        and engagement is not None
        and abs(engagement - reported) > 0.000100000001
    ):
        engagement = None
    rates.append([density, engagement])
print(json.dumps({"rates": rates, "scores": scores}))
