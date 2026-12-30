import csv
import json
from collections import Counter
from datetime import UTC, datetime
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

FILES = {
    "merged_visibility.csv",
    "reconciliation.csv",
    "anomaly_ctr_underperf.csv",
    "ctr_debug.csv",
    "schema_gaps.csv",
    "manifest.json",
}


def safe(v):
    if isinstance(v, str) and (
        v.lstrip().startswith(("=", "+", "-", "@", "＝", "＋", "－", "＠"))
        or v.startswith(("\t", "\r", "\n"))
    ):
        return "'" + v
    return v


def write(cfg, tables, sources):
    out = Path(cfg["output"]["directory"]).expanduser().resolve()
    if any(p.parent == out for p in cfg["inputs"].values()):
        raise ValueError("separate inputs and outputs")
    out.mkdir(parents=True, exist_ok=True, mode=0o700)
    existing = {name for name in FILES if (out / name).exists()}
    if any(
        (out / name).is_symlink()
        or ((out / name).exists() and not (out / name).is_file())
        for name in FILES
    ):
        raise ValueError("output destinations must be regular files")
    if existing:
        if (
            "manifest.json" not in existing
            or json.loads((out / "manifest.json").read_text()).get("producer")
            != "SAL 1.1"
        ):
            raise ValueError(
                "choose a fresh output directory or archive existing files"
            )
        prior = json.loads((out / "manifest.json").read_text())
        if not (existing - {"manifest.json"}) <= set(prior["files"]):
            raise ValueError("unmanaged report in output directory")
    pages = tables["merged_visibility.csv"]
    ledger = tables["reconciliation.csv"]
    now = datetime.now(UTC)
    metadata = {
        "run_id": uuid4().hex,
        "run_timestamp": int(now.timestamp()),
        "run_timestamp_iso": now.isoformat(),
        "schema_version": "1.1",
        "demo": cfg["demo"],
    }
    manifest = dict(
        **metadata,
        producer="SAL 1.1",
        sources=sources,
        incomplete_sources=[
            src
            for src in sources
            if not any(
                e["source"] == src and e["disposition"] in ("accepted", "aggregated")
                for e in ledger
            )
        ],
        files={k: len(v) for k, v in tables.items()},
        dispositions=Counter(e["disposition"] for e in ledger),
        settings={
            k: v for k, v in cfg.items() if k not in ("inputs", "output", "demo")
        },
    )
    with TemporaryDirectory(dir=out) as temp:
        stage = Path(temp)
        for name, rows in tables.items():
            keys = (
                list((ledger if name == "reconciliation.csv" else pages)[0])
                if (ledger if name == "reconciliation.csv" else pages)
                else ["url"]
            )
            with (stage / name).open("w", encoding="utf8", newline="") as f:
                writer = csv.DictWriter(f, fieldnames=keys + list(metadata))
                writer.writeheader()
                for row in rows:
                    writer.writerow({k: safe(v) for k, v in (row | metadata).items()})
        (stage / "manifest.json").write_text(
            json.dumps(manifest, indent=2, allow_nan=False), encoding="utf8"
        )
        # Publish the completion marker last. A failed replacement restores the prior run.
        previous = stage / "previous"
        previous.mkdir()
        moved = []
        try:
            for name in sorted(existing):
                (out / name).replace(previous / name)
            for name in [*tables, "manifest.json"]:
                (stage / name).replace(out / name)
                moved.append(name)
        except OSError:
            for name in moved:
                (out / name).unlink()
            for file in previous.iterdir():
                file.replace(out / file.name)
            raise
    return manifest
