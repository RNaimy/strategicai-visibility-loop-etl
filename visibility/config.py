import hashlib
import os
import re
from datetime import date
from pathlib import Path

import yaml

from .domain import FIELDS, anchors, normalize

ENV = {"screaming_frog": "FROG_CSV_PATH", "gsc": "GSC_CSV_PATH", "ga4": "GA4_CSV_PATH"}
SCHEMA = {
    "inputs": set(FIELDS),
    "site": {"base_url", "force_https", "strip_tracking", "strip_trailing_slash"},
    "periods": {"gsc", "ga4"},
    "aggregation": {"currency", "ga4_disjoint", "gsc_disjoint"},
    "scoring": {
        "enable",
        "allow_custom_data",
        "benchmark",
        "min_impressions",
        "min_position",
        "max_position",
        "margin",
        "curve",
        "relevance",
    },
    "output": {"directory", "write_slices"},
}


class UniqueLoader(yaml.SafeLoader):
    def construct_mapping(self, node, deep=False):
        result = super().construct_mapping(node, deep)
        if len(result) != len(node.value):
            raise ValueError("duplicate configuration key")
        return result


def require(ok, message):
    if not ok:
        raise ValueError(message)


def read_config(path="etl_config.yaml"):
    cfg = yaml.load(Path(path).read_text(encoding="utf8"), Loader=UniqueLoader)
    require(
        isinstance(cfg, dict) and set(cfg) == set(SCHEMA),
        "invalid configuration sections",
    )
    for group, keys in SCHEMA.items():
        require(
            isinstance(cfg[group], dict) and set(cfg[group]) == keys,
            f"missing or unknown {group} settings",
        )
    s = cfg["scoring"]
    site = cfg["site"]
    agg = cfg["aggregation"]
    for value in (
        s["enable"],
        s["allow_custom_data"],
        cfg["output"]["write_slices"],
        site["force_https"],
        site["strip_tracking"],
        site["strip_trailing_slash"],
        agg["ga4_disjoint"],
        agg["gsc_disjoint"],
    ):
        require(type(value) is bool, "expected boolean setting")
    require(
        agg["currency"] is None or re.fullmatch("[A-Z]{3}", str(agg["currency"])),
        "invalid currency",
    )
    for k in ("margin", "min_position", "max_position"):
        require(type(s[k]) in (int, float), "invalid numeric setting")
    require(
        isinstance(s["curve"], dict) and isinstance(s["relevance"], dict),
        "invalid scoring map",
    )
    points = anchors(s["curve"])
    require(
        1 <= s["min_position"] <= s["max_position"] <= len(points)
        and 0 <= s["margin"] <= 1,
        "invalid scoring limits",
    )
    require(
        type(s["min_impressions"]) is int and s["min_impressions"] >= 1,
        "invalid minimum impressions",
    )
    require(
        "STRIP_ALL_QUERY_PARAMS" not in os.environ,
        "remove unsafe STRIP_ALL_QUERY_PARAMS",
    )
    if "SITE_BASE" in os.environ:
        site["base_url"] = os.environ["SITE_BASE"]
    if site["base_url"] is not None:
        base = site["base_url"]
        require(
            isinstance(base, str) and re.fullmatch(r"https?://[^/?#]+/?", base),
            "base_url must be an origin",
        )
        normalize(base, site)
    for url, v in s["relevance"].items():
        require(
            isinstance(url, str)
            and normalize(url, site) == url
            and type(v) in (int, float)
            and 0 < v <= 100,
            "invalid relevance",
        )
    for period in cfg["periods"].values():
        if period is not None:
            require(
                isinstance(period, str) and period.count("/") == 1,
                "use YYYY-MM-DD/YYYY-MM-DD",
            )
            start, end = map(date.fromisoformat, period.split("/"))
            require(start <= end, "reversed period")
    for key, env in ENV.items():
        if env in os.environ:
            cfg["inputs"][key] = os.environ[env]
    for value in [*cfg["inputs"].values(), s["benchmark"], cfg["output"]["directory"]]:
        require(isinstance(value, str) and value.strip(), "empty path or benchmark")
    paths = [Path(cfg["inputs"][src]).expanduser().resolve() for src in ENV]
    require(len(set(paths)) == 3, "inputs must be distinct")
    for src, p in zip(ENV, paths, strict=True):
        require(p.is_file(), f"{src} input missing")
        require(p.suffix.lower() in (".csv", ".xlsx"), "use CSV or XLSX")
        require(0 < p.stat().st_size <= 50_000_000, f"{src} file empty or over 50 MB")
    demo = Path(__file__).resolve().parents[1] / "data_demo"
    flags = [p.is_relative_to(demo) for p in paths]
    require(all(flags) or not any(flags), "supply all three custom sources together")
    if all(flags):
        for src, p in zip(ENV, paths, strict=True):
            require(
                p == demo / f"{src}_export.csv"
                and hashlib.sha256(p.read_bytes().replace(b"\r\n", b"\n")).hexdigest()
                == DEMO_HASH[src],
                "use original example files or move all custom data outside data_demo",
            )
    cfg["demo"] = all(flags)
    cfg["inputs"] = dict(zip(ENV, paths, strict=True))
    return cfg


DEMO_HASH = {
    "ga4": "34030dd8d54f5126f2f1243f320b4aa27383a63a81530702d4650437efe08084",
    "gsc": "a55403dc68f87c0762024a437dcd43d4d90a7ae62934ce28a1d572d6230c01ab",
    "screaming_frog": "fee79c444e764ef7541caedff3ecbb07889aaa325add9ae1ca44ce3accae1626",
}
