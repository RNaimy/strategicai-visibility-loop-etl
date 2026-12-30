import csv
import json
import os
import subprocess
import sys
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

import yaml
from openpyxl import Workbook

from visibility.adapters import columns
from visibility.config import read_config
from visibility.export import safe


class Workflow(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.config = self.root / "config.yaml"
        self.out = self.root / "result"
        self.cfg = yaml.safe_load(Path("etl_config.yaml").read_text())
        self.cfg["output"]["directory"] = str(self.out)

    def save(self):
        self.config.write_text(yaml.safe_dump(self.cfg))

    def cli(self, code=0, **env):
        self.save()
        r = subprocess.run(
            [sys.executable, "etl_merge.py", "--config", str(self.config)],
            env={"PATH": os.environ["PATH"], **env},
            check=False,
            capture_output=True,
            text=True,
        )
        self.assertEqual(r.returncode, code, r.stderr + r.stdout)
        return r

    def rows(self, file="merged_visibility.csv"):
        with (self.out / file).open(newline="") as f:
            return list(csv.DictReader(f))

    def custom(self):
        for key, text in {
            "screaming_frog": "Address,Title 1,Canonical Link Element 1,Schema Status\n/A,=1+1,/B,absent\n/E,Hello,/E,present\n",
            "gsc": "Top pages,Clicks,Impressions,Position\n/A,0,100,2.8\n/B,,100,3\nbad,1,2,3\n",
            "ga4": "Landing page,Sessions,Engaged sessions,Key events\n/A,0,0,0\n/C,4,2,1\n",
        }.items():
            path = self.root / (key + ".csv")
            path.write_text(text)
            self.cfg["inputs"][key] = str(path)
        self.cfg["site"]["base_url"] = "https://shop.test"

    def test_demo(self):
        self.cli()
        rows = self.rows()
        self.assertEqual(len(rows), 20)
        for key, value in {
            "clicks": 3423,
            "impressions": 171300,
            "sessions": 26830,
            "engaged_sessions": 16200,
            "conversions": 368,
            "estimated_incremental_clicks": 16723.4,
        }.items():
            self.assertAlmostEqual(sum(float(r[key]) for r in rows), value)
        self.assertEqual(
            sum(r["schema_status"] == "source_unavailable" for r in rows), 20
        )
        self.assertEqual(len(self.rows("reconciliation.csv")), 60)
        self.assertFalse((self.out / "ctr_debug.csv").exists())
        self.assertEqual(
            next(r for r in rows if r["position"] == "2.8")["missed_clicks"], "5120.0"
        )

    def test_optional_and_recovery(self):
        self.cfg["output"]["write_slices"] = True
        self.cli()
        self.assertEqual(self.rows("ctr_debug.csv"), self.rows())
        self.assertEqual(self.rows("schema_gaps.csv"), [])
        old = self.rows()
        self.cli(1, GSC_CSV_PATH="missing")
        self.assertEqual(self.rows(), old)
        self.cfg["scoring"]["enable"] = False
        self.cfg["output"]["write_slices"] = False
        self.cli()
        self.assertTrue(all(r["missed_clicks"] == "" for r in self.rows()))
        self.assertFalse((self.out / "ctr_debug.csv").exists())

    def test_missing(self):
        self.cfg["inputs"]["gsc"] = "missing.csv"
        self.cli(1)
        self.assertFalse(self.out.exists())
        self.cli(GSC_CSV_PATH="data_demo/gsc_export.csv")

    def test_no_mixing(self):
        self.custom()
        self.cli(1, GA4_CSV_PATH="data_demo/ga4_export.csv")

    def test_union(self):
        self.custom()
        self.cfg["periods"]["ga4"] = "2025-01-01/2025-01-31"
        self.cli()
        a, b, c, e = self.rows()
        self.assertEqual(a["title"], "'=1+1")
        self.assertEqual(a["engagement_rate"], "")
        self.assertEqual(a["clicks"], "0")
        self.assertEqual(a["score_reason"], "disabled")
        self.assertEqual(b["clicks_state"], "missing")
        self.assertEqual(c["membership"], "ga4")
        self.assertEqual(c["ga4_period"], self.cfg["periods"]["ga4"])
        self.assertEqual(c["key_events"], "1.0")
        self.assertEqual(e["clicks_state"], "source_absent")
        records = self.rows("reconciliation.csv")
        self.assertEqual(len(records), 7)
        self.assertEqual(sum(r["disposition"] == "rejected" for r in records), 1)
        self.assertIn("different", [r["canonical_state"] for r in records])
        self.cfg["scoring"]["allow_custom_data"] = True
        self.cfg["output"]["write_slices"] = True
        self.cli()
        self.assertEqual(self.rows()[0]["score_reason"], "review page identity")
        f = self.root / "screaming_frog.csv"
        f.write_text(f.read_text().replace("/B,absent", "/A,absent"))
        self.cli()
        self.assertEqual(self.rows()[0]["missed_clicks"], "15.8")
        self.assertEqual(len(self.rows("schema_gaps.csv")), 1)
        self.assertEqual(
            json.loads((self.out / "manifest.json").read_text())["sources"]["ga4"][
                "mapping"
            ]["url"],
            "Landing page",
        )

    def test_duplicate(self):
        self.custom()
        with (self.root / "gsc.csv").open("a") as f:
            f.write("/A,2,100,3.2\n")
        with (self.root / "screaming_frog.csv").open("a") as f:
            f.write("/A?utm_x=test,second,/C,invalid\n")
        self.cli()
        a = self.rows()[0]
        self.assertEqual(a["clicks_state"], "conflict")
        self.assertEqual(a["title"], "")
        self.assertEqual(
            sum(r["disposition"] == "held" for r in self.rows("reconciliation.csv")), 4
        )
        self.cfg["aggregation"]["gsc_disjoint"] = True
        self.cli()
        self.assertEqual(self.rows()[0]["position"], "3.0")

    def test_malformed(self):
        self.custom()
        (self.root / "gsc.csv").write_text("url,clicks\n/A,1,extra\n")
        self.cli(2)
        self.assertIn(
            "column count mismatch",
            [r["reason"] for r in self.rows("reconciliation.csv")],
        )
        (self.root / "gsc.csv").write_text("url,clicks\n/A,1\n")
        self.cli()

    def test_excel(self):
        self.custom()
        book = Workbook()
        sheet = book.active
        sheet.append(["url", "clicks", "impressions", "position"])
        sheet.append(["/A", 3, 100, 4.5])
        path = self.root / "gsc.xlsx"
        book.save(path)
        self.cfg["inputs"]["gsc"] = str(path)
        self.cli()
        self.assertEqual(self.rows()[0]["ctr"], "0.03")
        sheet.append(["/B", "=1+1", 100, 4])
        book.save(path)
        self.cli(1)

    def test_invalid_config(self):
        for group, key, value in [
            ("output", "write_slices", "false"),
            ("site", "force_https", 1),
            ("scoring", "min_position", 0),
            ("scoring", "max_position", 55),
            ("scoring", "margin", 2),
            ("scoring", "min_impressions", 0),
            ("aggregation", "currency", "$"),
            ("inputs", "gsc_csv", "other"),
            ("periods", "ga4", "2025-02-02/2025-01-01"),
        ]:
            old = self.cfg[group].copy()
            self.cfg[group][key] = value
            self.save()
            with self.assertRaises(ValueError):
                read_config(self.config)
            self.cfg[group] = old
        self.save()
        with self.config.open("a") as f:
            f.write("inputs: {}\n")
        with self.assertRaises(ValueError):
            read_config(self.config)
        with (
            patch.dict(os.environ, STRIP_ALL_QUERY_PARAMS="true"),
            self.assertRaises(ValueError),
        ):
            read_config()

    def test_export_boundary(self):
        for v in [" =1", "@a", "+1", "-1", "\ttext", "\n=3"]:
            self.assertEqual(safe(v), "'" + v)
        self.assertEqual(safe(-1), -1)
        self.out.mkdir()
        file = self.out / "merged_visibility.csv"
        file.write_text("prior")
        self.cli(1)
        self.assertEqual(file.read_text(), "prior")

    def test_ambiguous(self):
        for h in [["Top pages", "url"], ["Other"], ["url", "clicks", "Clicks"]]:
            with self.assertRaises(ValueError):
                columns(h, "gsc")

    def test_sensitive_urls_and_periods(self):
        self.custom()
        self.cfg["periods"] = {
            "ga4": "2025-01-01/2025-01-31",
            "gsc": "2025-02-01/2025-02-28",
        }
        with (self.root / "gsc.csv").open("a") as f:
            f.write("/private?access_token=PRIVATE_MARKER,0,10,2\n")
        self.cli()
        self.assertEqual(self.rows()[0]["period_alignment"], "different")
        for path in self.out.iterdir():
            self.assertNotIn("PRIVATE_MARKER", path.read_text())

    def test_ga4_partition(self):
        self.custom()
        with (self.root / "ga4.csv").open("a") as f:
            f.write("/C,2,1,1\n")
        self.cli()
        self.assertEqual(self.rows()[2]["sessions_state"], "conflict")
        self.cfg["aggregation"]["ga4_disjoint"] = True
        self.cli()
        self.assertEqual(self.rows()[2]["sessions"], "6")

    def test_empty_or_wrong_source(self):
        self.custom()
        (self.root / "gsc.csv").write_text("url,sessions\n/A,1\n")
        self.cli(1)
        (self.root / "gsc.csv").write_text("")
        self.cli(1)

    def test_duplicate_even_if_declared_disjoint(self):
        self.custom()
        self.cfg["aggregation"]["gsc_disjoint"] = True
        (self.root / "gsc.csv").write_text(
            "url,clicks,impressions,position\n/A,1,100,2\n/A,1,100,2\n"
        )
        self.cli(2)
        self.assertEqual(self.rows()[0]["clicks_state"], "conflict")
        self.assertIn(
            "duplicate record", [r["reason"] for r in self.rows("reconciliation.csv")]
        )

    def test_rollback_on_write_failure(self):
        from visibility.export import write
        from visibility.pipeline import run

        self.cli()
        before = {p.name: p.read_bytes() for p in self.out.iterdir()}
        cfg = read_config(self.config)
        tables, sources = run(cfg)
        replace = Path.replace

        def fail_once(file, dest):
            if dest == self.out / "manifest.json" and file.parent.name != "previous":
                raise OSError("simulated interruption")
            return replace(file, dest)

        with patch.object(Path, "replace", fail_once), self.assertRaises(OSError):
            write(cfg, tables, sources)
        self.assertEqual(before, {p.name: p.read_bytes() for p in self.out.iterdir()})
