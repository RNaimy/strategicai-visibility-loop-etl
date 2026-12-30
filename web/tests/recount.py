"""Independent arithmetic on synthetic source exports and Chromium readback."""

import csv
import json
import math
import re
from collections import Counter
from pathlib import Path
from urllib.parse import urlsplit

root = Path("test-output")
data = json.loads((root / "audit.json").read_text())


def rows(k):
    with (root / (k + ".csv")).open(encoding="utf-8-sig", newline="") as f:
        return list(csv.DictReader(f))


def check(a, b):
    assert a == b or (
        a is not None
        and b is not None
        and math.isclose(a, b, abs_tol=1e-8, rel_tol=1e-12)
    ), (a, b)


def rates(text):
    return re.findall(r"\d+(?:\.\d+)?%", text)


def pct(a, b):
    return f"{100 * a / b:.2f}%"


for days in (7, 14, 28):
    db = data[str(days)]
    s = db["summary"]
    assert (
        s["cfg"]["periods"]["gsc"]
        == s["cfg"]["periods"]["ga4"]
        == f"2026-06-{29 - days:02d}/2026-06-28"
    )

    def metrics(day):
        c, i, e = [
            sum(r[k] for r in day) for k in ("clicks", "impressions", "key_events")
        ]
        return c, i, c / i, e

    old, new = metrics(s["daily"][:days]), metrics(s["daily"][days:])
    delta = [f"{abs(x / y - 1) * 100:.1f}%" for x, y in zip(new, old, strict=True)]
    delta.insert(2, pct(*new[:2]))
    assert rates(db["text"])[:5] == delta, (days, delta, rates(db["text"]))
    print(days, "days", new, delta)
sf = {r["Address"]: r for r in rows("screaming_frog")}
g = {r["Top pages"]: r for r in rows("gsc")}
allga = rows("ga4")
ga = {
    r["Landing page"]: r
    for r in allga
    if r["Landing page"].startswith("https://")
    and sum(a["Landing page"] == r["Landing page"] for a in allga) == 1
}
assert [len(sf), len(g), len(ga)] == s["counts"] == [46, 45, 44]
assert len(sf.keys() & g.keys() & ga.keys()) == s["matched"] == 40
assert (s["held"], s["rejected"]) == (2, 1)
assert (
    tuple(sum(int(r[k]) for r in g.values()) for k in ["Clicks", "Impressions"])
    == new[:2]
    == (19935, 381011)
)
v, e, k, r = [
    sum(int(a[col]) for a in ga.values())
    for col in ["Sessions", "Engaged sessions", "Key events", "Total revenue"]
]
assert (v, e, k, r) == (29658, 17934, 1398, 60426)
assert pct(e, v) in data["business"] and f"{100 * k / v:.2f}" in data["business"]
anchors = (
    [0, 0.3, 0.2, 0.15, 0.095, 0.095, 0.06, 0.06, 0.04, 0.04]
    + [0.03] * 3
    + [0.02] * 3
    + [0.015] * 6
)
gains = {}
weak = 0
for page in db["pages"]:
    url = page["url"]
    raw = g.get(url, {})
    pos = float(raw.get("Position") or 0)
    i, c = int(raw.get("Impressions", 0)), int(raw.get("Clicks", 0))
    a = ga.get(url, {})
    sessions = int(a.get("Sessions", 0))
    eng = int(a.get("Engaged sessions", 0)) / sessions if sessions else None
    density = int(a["Key events"]) * 100 / sessions if sessions else None
    weak += bool(sessions >= 100 and density < 3)
    for key, value in {
        "clicks": c if raw else None,
        "impressions": i or None,
        "position": pos or None,
        "ctr": c / i if i else None,
        "ctr_pct": c / i * 100 if i else None,
        "click_share": c / 19935 if raw else None,
        "valid_engagement": eng,
        "engagement_rate_pct": eng * 100 if eng else None,
        "event_density": density,
    }.items():
        check(page[key], value)
    crawl = sf.get(url, {})
    different = crawl.get("Canonical", url) != url
    expected = None
    if pos and not different:
        lo = int(pos)
        expected = anchors[lo] + (pos - lo) * (anchors[math.ceil(pos)] - anchors[lo])
    gain = None if expected is None else max(0, round(i * (expected - 0.002) - c, 9))
    for key in ["estimated_incremental_clicks", "priority_score", "missed_clicks"]:
        check(page[key], gain)
    check(page["expected_ctr"], expected)
    if gain:
        gains[url] = gain
    tech = bool(
        crawl
        and (
            int(crawl["Status Code"]) >= 300 or crawl["Indexability"] == "Non-indexable"
        )
    )
    rules = {
        "CTR": bool(gain),
        "Technical": tech + (crawl.get("Schema status") in ["absent", "invalid"]),
        "Ranking": 10 < pos <= 20 and i >= 1000,
        "Content": 4 <= pos <= 10 and i >= 1000 and c / i < 0.03,
        "Links": bool(
            crawl
            and not different
            and not tech
            and int(crawl["Inlinks"]) < 4
            and i >= 1000
        ),
        "Outcomes": (sessions >= 100 and eng < 0.5) + (sessions >= 100 and density < 3),
        "Evidence": not (pos and crawl and a) or different,
    }
    assert Counter(page["kinds"]) == Counter(rules), (url, page["kinds"], rules)
assert weak == s["bi"]["weak"] == 11
check(s["estimated"], sum(gains.values()))
for rank, action in enumerate(db["plan"], 1):
    page = db["pages"][action["id"]]
    kind = action["kind"]
    sev = 0
    fields = ["clicks", "impressions", "position"]
    if kind == "Technical":
        sev = (
            1
            if "structured" in action["title"]
            else 3
            if page["status_code"] >= 400
            else 2
        )
        fields = ["status_code", "indexability"]
    if kind == "Outcomes":
        fields = ["sessions", "valid_engagement", "event_density"]
    if kind == "Evidence":
        fields = ["clicks", "impressions", "sessions", "status_code"]
    evidence = 0.5 + 0.5 * sum(page[x] is not None for x in fields) / len(fields)
    score = (
        10 + min(60, gains[page["url"]] if kind == "CTR" else 0) + 10 * sev
    ) * evidence
    if kind not in ["Technical", "Evidence"]:
        score *= 1 - 2 / 720
    check(action["points"], round(score, 6))
    assert action["priority_rank"] == rank and (
        rank == 1 or db["plan"][rank - 2]["points"] >= action["points"]
    )
print(
    len(db["pages"]),
    "pages",
    len(db["plan"]),
    "actions",
    len(gains),
    "positive scenarios",
    sum(gains.values()),
)
geo = data["geo"]


def cohort(obs):
    return Counter(
        tuple(
            x[k]
            for k in ["platform", "model", "prompt", "conditions", "target", "intent"]
        )
        for x in obs
    )


for month in ["05", "06"]:
    obs = [x for x in rows("observations") if x["start"][5:7] == month]
    assert len(
        {
            (x["platform"], x["model"], x["prompt"], x["timestamp"], x["conditions"])
            for x in obs
        }
    ) == len(obs)
    valid = [x for x in obs if x["status"] == "completed"]
    known = [x for x in valid if x["brand"] != "unknown"]
    if month == "05":
        before = cohort(valid), cohort(known)
    else:
        assert before == (cohort(valid), cohort(known))


def hit(x):
    return x["target"] in x["citations"].split("|")


expected = [
    pct(sum(map(hit, valid)), len(valid)),
    pct(sum(x["brand"] == "yes" for x in known), len(known)),
    pct(len({x["prompt"] for x in valid}), len({x["prompt"] for x in obs})),
    pct(sum(bool(x["competitors"]) for x in valid), len(valid)),
]
for platform in dict.fromkeys(x["platform"] for x in obs):
    subset = [x for x in valid if x["platform"] == platform]
    h = sum(map(hit, subset))
    expected.append(f"{100 * h / len(subset):.1f}".removesuffix(".0") + "%")
    print(platform, h, len(subset))
expected.append(f"{100 * len(valid) / len(obs):.1f}%")
assert rates(data["obs"]) == expected, (rates(data["obs"]), expected)
assert sum(not x["citations"] for x in valid) == 9
for field, col in [("citations", "distribution"), ("competitors", "rivals")]:
    freq = Counter(
        u
        for x in valid
        for u in {
            u if col == "distribution" else urlsplit(u).hostname
            for u in x[field].split("|")
            if u
        }
    )
    assert dict(freq) == {x["name"]: x["count"] for x in geo[col]}
rr = [x for x in rows("referrals") if x["start"] == "2026-06-01"]
ref = [pct(440, 777), pct(391, 690), pct(440, 777)]
ref += [pct(int(x["engaged_sessions"]), int(x["sessions"])) for x in rr]
ref += ref[3:9]
assert rates(data["ref"]) == ref, (rates(data["ref"]), ref)
print("Observatory", expected, "Referrals", ref)
for name, n in [("business", 48), ("pages", 48), ("opportunities", 79)]:
    records = data[name + "Rows"]
    assert len(records) == n
    for url, rate in records:
        if name == "business":
            a = ga.get(url)
            expected = (
                pct(int(a["Engaged sessions"]), int(a["Sessions"])) if a else None
            )
        else:
            a = g.get(url)
            expected = pct(int(a["Clicks"]), int(a["Impressions"])) if a else None
        assert rate == expected, (url, rate, expected)
    print(name, n, "displayed rates or blanks matched")

# Independently reconstruct the four groups of unranked investigations.
signals = []
for intent in {x["intent"] for x in obs}:
    planned = {x["prompt"] for x in obs if x["intent"] == intent}
    answered = {x["prompt"] for x in valid if x["intent"] == intent}
    if planned - answered:
        signals.append((intent, f"{len(answered)} of {len(planned)} prompts completed"))
for x in rr:
    if x["medium"] == "referral" and x["source"] == "perplexity.ai":
        assert x["key_events"] == "0" and int(x["sessions"]) >= 100
        signals.append(
            (x["landing"], x["sessions"] + " AI referral sessions · zero events")
        )
for x in rows("diagnostics"):
    u = x["url"]
    record = next(r for r in geo["pageRows"] if r["url"] == u)
    for field in (
        "entity",
        "organization",
        "extractability",
        "references",
        "freshness",
        "topical_context",
    ):
        assert record["diagnostics"][field] == (x[field] or "missing")
        if x[field] == "issue":
            signals.append((u, field.replace("_", " ") + " · " + x["evidence"]))
    tests = sum(r["target"] == u for r in valid)
    seen = sum(u in r["citations"].split("|") for r in valid)
    assert record["seen"] == seen and record["valid"] == tests
    c, i = int(g[u]["Clicks"]), int(g[u]["Impressions"])
    if not seen and tests and c >= 100:
        signals.append(
            (u, f"{c} GSC clicks · 0 citations across {tests} target answers")
        )
    if seen and i >= 1000 and c / i < 0.03:
        signals.append(
            (u, f"{seen} citing answers · {i} impressions · {pct(c, i)} CTR")
        )
assert sorted(signals) == sorted((x["subject"], x["signal"]) for x in geo["findings"])
print(len(signals), "investigations and eight reviewer records matched")
