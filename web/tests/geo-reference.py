"""Recount the bundled fictional CSVs independently of the browser engine."""

import csv
from pathlib import Path


def rows(table, start):
    with (Path("test-output") / (table + ".csv")).open(
        encoding="utf-8-sig", newline=""
    ) as f:
        return [row for row in csv.DictReader(f) if row["start"] == start]


for start, hits, mentions, expected in [
    ("2026-05-04", 13, 16, (690, 391, 22, 924)),
    ("2026-06-01", 11, 14, (777, 440, 25, 1050)),
]:
    data = rows("observations", start)
    valid = [r for r in data if r["status"] == "completed"]
    assert (len(data), len(valid)) == (32, 25)
    assert len({r["prompt"] for r in valid}) == 7
    assert len({r["prompt"] for r in data}) == 8
    assert sum(r["target"] in r["citations"].split("|") for r in valid) == hits
    assert sum(r["brand"] == "yes" for r in valid) == mentions
    assert sum(r["brand"] != "unknown" for r in valid) == 24
    assert sum(bool(r["competitors"]) for r in valid) == 8
    sources = {
        "chatgpt.com",
        "perplexity.ai",
        "gemini.google.com",
        "copilot.microsoft.com",
        "claude.ai",
        "grok.com",
    }
    visits = [
        r
        for r in rows("referrals", start)
        if r["medium"] == "referral" and r["source"] in sources
    ]
    sums = tuple(
        sum(int(r[k]) for r in visits)
        for k in ["sessions", "engaged_sessions", "key_events", "revenue"]
    )
    assert sums == expected, sums
    print(
        start,
        hits,
        "target hits",
        mentions,
        "known mentions",
        sums,
        "sessions, engaged, events, USD",
    )
