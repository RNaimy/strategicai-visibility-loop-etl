"""Strict local readers. Each input row retains a source record number."""

import csv
import re
from zipfile import ZipFile

from .domain import FIELDS

ALIASES = {
    "url": [
        "Address",
        "Top pages",
        "Page",
        "Page URL",
        "pageLocation",
        "Landing page",
        "Landing page + query string",
        "Page path",
        "Page path + query string",
        "Page path and query string",
        "Landing page and query string",
        "Page path and screen class",
    ],
    "title": ["Title 1", "Page title"],
    "meta_description": ["Meta Description 1", "Description"],
    "status_code": ["HTTP status"],
    "click_depth": ["Crawl depth", "Depth"],
    "inlinks": ["Inbound links"],
    "canonical": ["Canonical Link Element 1", "Canonical URL"],
    "schema_types": ["Structured data", "Schema"],
    "h1": ["H1-1"],
    "position": ["Avg position", "Average position"],
    "clicks": ["Total clicks"],
    "impressions": ["Total impressions"],
    "avg_engagement_time": ["Average engagement time"],
    "avg_session_duration": ["Average session duration"],
    "engagement_per_session": ["Average engagement time per session"],
    "revenue": ["Total revenue"],
}


def slug(v):
    return re.sub("[^a-z0-9]", "", v.lower())


def columns(headers, src):
    tokens = [slug(h) for h in headers]
    if "" in tokens or len(tokens) != len(set(tokens)):
        raise ValueError(f"{src} blank or duplicate headers")
    mapping = {}
    for key in ("url", *FIELDS[src]):
        options = {slug(v) for v in [key, *ALIASES.get(key, [])]}
        hits = [i for i, t in enumerate(tokens) if t in options]
        if len(hits) > 1:
            raise ValueError(f"{src} ambiguous {key}")
        if hits:
            mapping[key] = hits[0]
    if "url" not in mapping:
        raise ValueError(f"{src} requires a URL column")
    if len(mapping) == 1:
        raise ValueError(f"{src} requires at least one supported field besides URL")
    return mapping


def records(path):
    if path.suffix.lower() == ".csv":
        with path.open(encoding="utf-8-sig", newline="") as f:
            yield from csv.reader(f, strict=True)
    else:
        from openpyxl import load_workbook

        with ZipFile(path) as z:
            if (
                sum(x.file_size for x in z.infolist()) > 100_000_000
                or len(z.infolist()) > 2000
            ):
                raise ValueError("workbook too large")
        book = load_workbook(path, read_only=True, keep_links=False)
        try:
            if len(book.worksheets) != 1:
                raise ValueError("supply one sheet")
            sheet = book.worksheets[0]
            if (sheet.max_row or 0) > 250001 or (sheet.max_column or 0) > 256:
                raise ValueError("worksheet too large")
            for row in sheet:
                if any(c.data_type == "f" for c in row):
                    raise ValueError("export workbook values without formulas")
                yield [str(c.value) if c.value is not None else "" for c in row]
        finally:
            book.close()


def read(path, src):
    rows = records(path)
    try:
        header: list[str] = next(
            (r for r in rows if r and not r[0].startswith("#")), []
        )
        if len(header) > 256:
            raise ValueError("too many columns")
        mapping = columns(header, src)
        data: list[tuple[int, dict | None]] = []
        for n, row in enumerate(rows, 1):
            if n > 250000:
                raise ValueError("too many rows")
            if len(row) != len(header):
                data.append((n, None))
            else:
                fields = {k: row[i] for k, i in mapping.items()}
                fields["_record"] = tuple(row)
                data.append((n, fields))
        return data, {k: header[i] for k, i in mapping.items()}, header
    finally:
        rows.close()
