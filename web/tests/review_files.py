"""Build offline review files from the demo exports created by npm run geo."""
import csv
from pathlib import Path

from openpyxl import Workbook

out = Path("test-output")
book = Workbook()
with (out / "ga4.csv").open(encoding="utf-8-sig", newline="") as stream:
    rows = csv.reader(stream)
    book.active.append(next(rows))
    for url, *metrics in rows:
        book.active.append([url, *map(int, metrics)])
book.save(out / "ga4.xlsx")
book.active["A10002"] = "/too-many"
book.save(out / "over-limit.xlsx")
(out / "broken.csv").write_text('Top pages,Clicks\n"/missing-quote,2\n')
(out / "over-limit.csv").write_text("Top pages,Clicks\n" + "/a,1\n" * 10001)
for key, header, suffix in [
    ("screaming_frog", "Address,Status Code,Title 1", "200,Trail guide"),
    ("gsc", "Top pages,Clicks,Impressions,Position", "3,150,4.8"),
    ("ga4", "Landing page,Sessions,Engaged sessions,Key events", "42,24,2"),
]:
    for mode in ("matched", "unmatched"):
        group = "" if mode == "matched" else key + "/"
        with (out / f"{mode}-{key}.csv").open("w") as f:
            print(header, file=f)
            for i in range(10000):
                print(f"https://demo.example/item/{group}{i},{suffix}", file=f)
