"""Deterministic page rules. No filesystem or configuration reads."""

import math
import re
from urllib.parse import unquote_plus, urljoin, urlsplit

GSC = ("clicks", "impressions", "position", "ctr")
ADDITIVE = ("sessions", "engaged_sessions", "conversions", "key_events", "revenue")
GA4 = ADDITIVE + (
    "users",
    "total_users",
    "active_users",
    "avg_engagement_time",
    "avg_session_duration",
    "engagement_per_session",
    "engagement_rate",
)
CRAWL = (
    "status_code",
    "title",
    "meta_description",
    "click_depth",
    "inlinks",
    "word_count",
    "schema_types",
    "schema_status",
    "canonical",
    "indexability",
    "h1",
)
FIELDS = {"screaming_frog": CRAWL, "gsc": GSC, "ga4": GA4}


def normalize(raw: str, site: dict) -> str:
    raw = raw.strip()
    if not raw or re.search(r"[\s\\\x00-\x1f\x7f]|%(?![\da-fA-F]{2})", raw):
        raise ValueError("invalid URL")
    if "#" in raw and raw.partition("#")[2].startswith(("/", "!")):
        raise ValueError("hash-routed page requires review")
    if raw.startswith("/"):
        if not site["base_url"] or raw.startswith("///"):
            raise ValueError("relative URL needs base")
        raw = urljoin(site["base_url"], raw)
    p = urlsplit(raw)
    if (
        p.scheme not in ("http", "https")
        or not p.hostname
        or p.username is not None
        or p.port == 0
        or p.netloc.endswith(":")
    ):
        raise ValueError("invalid authority")
    if ":" not in p.hostname and any(
        not re.fullmatch(r"(?!-)[\w-]{1,63}(?<!-)", label)
        for label in p.hostname.split(".")
    ):
        raise ValueError("invalid hostname")
    path = p.path or "/"
    if site["strip_trailing_slash"] and path.endswith("/") and path != "/":
        path = path[:-1]
    scheme = "https" if site["force_https"] else p.scheme
    if any(
        unquote_plus(item.partition("=")[0]).casefold()
        in {
            "token",
            "access_token",
            "api_key",
            "apikey",
            "password",
            "secret",
            "signature",
            "auth",
            "sessionid",
            "code_verifier",
        }
        for item in p.query.split("&")
    ):
        raise ValueError("sensitive query")
    parts = [
        x
        for x in p.query.split("&")
        if not (
            site["strip_tracking"]
            and unquote_plus(x.partition("=")[0]).lower().startswith("utm_")
        )
    ]
    query = "&".join(parts)
    return f"{scheme}://{p.netloc.lower()}{path}" + ("?" + query if query else "")


def anchors(curve: dict) -> dict:
    points: dict[int, float] = {}
    for key, val in curve.items():
        if (
            not re.fullmatch(r"[1-9]\d{0,3}(-[1-9]\d{0,3})?", str(key))
            or type(val) not in (int, float)
            or not 0 <= val <= 1
        ):
            raise ValueError("invalid CTR anchor")
        ends = list(map(int, str(key).split("-")))
        if ends[-1] < ends[0]:
            raise ValueError("reversed CTR range")
        for n in range(ends[0], ends[-1] + 1):
            if n in points:
                raise ValueError("overlapping CTR ranges")
            points[n] = val
    if not points or min(points) != 1 or len(points) != max(points):
        raise ValueError("incomplete CTR curve")
    return points


def expected(position, points):
    if position is None or not 1 <= position <= len(points):
        return None
    lo, hi = math.floor(position), math.ceil(position)
    return points[lo] + (points[hi] - points[lo]) * (position - lo)


def number(row, key):
    if key not in row:
        return None, "unavailable"
    token = row[key].strip()
    if not token:
        return None, "missing"
    rate = key in ("ctr", "engagement_rate")
    percent = rate and token.endswith("%")
    if percent:
        token = token[:-1].strip().replace(",", ".")
    if not rate and re.fullmatch(r"\d{1,3}(,\d{3})+(\.\d+)?", token):
        token = token.replace(",", "")
    if not re.fullmatch(r"-?\d+(\.\d+)?", token):
        return None, "invalid"
    v = float(token) / (100 if percent else 1)
    if (
        not math.isfinite(v)
        or abs(v) > 2**53 - 1
        or (v < 0 and key != "revenue")
        or (rate and v > 1)
        or (key == "position" and v < 1)
    ):
        return None, "invalid"
    if key in (
        "clicks",
        "impressions",
        "users",
        "active_users",
        "total_users",
        "sessions",
        "engaged_sessions",
        "inlinks",
        "word_count",
        "click_depth",
        "status_code",
    ):
        if not v.is_integer() or (key == "status_code" and not 100 <= v <= 599):
            return None, "invalid"
        return int(v), "observed"
    return v, "observed"


def metrics(rows, keys):
    data = {k: [number(r, k) for r in rows] for k in keys}
    result: dict = {}
    for k, items in data.items():
        states = {s for _, s in items}
        state = (
            next(
                (s for s in ("invalid", "missing", "unavailable") if s in states),
                "observed",
            )
            if rows
            else "source_absent"
        )
        result[k + "_state"] = state
        result[k] = items[0][0] if len(rows) == 1 else None
    return data, result


def search(rows):
    data, out = metrics(rows, GSC)
    out["reported_ctr"] = out.pop("ctr")
    out["reported_ctr_state"] = (
        out.pop("ctr_state") if len(rows) <= 1 else "unavailable"
    )
    if len(rows) > 1:
        out.pop("ctr_state")
    out.update(
        ctr=None,
        ctr_state="unavailable" if rows else "source_absent",
        position_weight=0,
        ctr_conflict=False,
    )
    if not rows:
        return out
    for key in ("clicks", "impressions"):
        if out[key + "_state"] == "observed":
            out[key] = sum(v for v, _ in data[key])
    weighted = [
        (p, w)
        for (p, _), (w, _) in zip(data["position"], data["impressions"], strict=True)
        if p is not None and w
    ]
    weight = sum(w for _, w in weighted)
    out["position_weight"] = weight
    out["position"] = sum(p * w for p, w in weighted) / weight if weight else None
    if weight and (out["impressions"] != weight or out["position_state"] != "observed"):
        out["position_state"] = "partial"
    elif not weight and out["position_state"] == "observed":
        out["position_state"] = "unavailable"
    invalid = any(
        c is not None and i is not None and c > i
        for (c, _), (i, _) in zip(data["clicks"], data["impressions"], strict=True)
    )
    out["ctr_conflict"] = any(
        state == "invalid"
        or (
            rate is not None
            and c is not None
            and i
            and abs(rate - c / i) > 0.0001 + 1e-12
        )
        for (rate, state), (c, _), (i, _) in zip(
            data["ctr"], data["clicks"], data["impressions"], strict=True
        )
    )
    if invalid:
        out["ctr_state"] = "invalid"
    elif out["impressions"] and out["clicks"] is not None:
        out.update(ctr=out["clicks"] / out["impressions"], ctr_state="derived")
    return out


def analytics(rows, disjoint=False, currency=None):
    data, out = metrics(rows, GA4)
    out["reported_engagement_rate"] = out.pop("engagement_rate")
    out["reported_engagement_rate_state"] = out.pop("engagement_rate_state")
    out.update(
        engagement_rate=None,
        engagement_rate_state="unavailable" if rows else "source_absent",
    )
    if len(rows) > 1:
        out["reported_engagement_rate_state"] = "unavailable"
        for k in GA4:
            if k == "engagement_rate" or out[k + "_state"] != "observed":
                continue
            if disjoint and k in ADDITIVE and (k != "revenue" or currency):
                out[k] = sum(v for v, _ in data[k])
            elif (
                disjoint
                and k in ("avg_session_duration", "engagement_per_session")
                and out["sessions"]
            ):
                out[k] = (
                    sum(
                        v * w
                        for (v, _), (w, _) in zip(
                            data[k], data["sessions"], strict=True
                        )
                    )
                    / out["sessions"]
                )
            else:
                out[k + "_state"] = "unavailable"
    if any(
        e is not None and s is not None and e > s
        for (e, _), (s, _) in zip(
            data["engaged_sessions"], data["sessions"], strict=True
        )
    ):
        out["engagement_rate_state"] = "invalid"
    elif out["sessions"] and out["engaged_sessions"] is not None:
        out.update(
            engagement_rate=out["engaged_sessions"] / out["sessions"],
            engagement_rate_state="derived",
        )
    return out


def crawl(rows):
    row = rows[0] if len(rows) == 1 else {}
    out = {k: row.get(k) for k in CRAWL}
    for k in ("status_code", "inlinks", "word_count", "click_depth"):
        out[k], out[k + "_state"] = number(row, k) if rows else (None, "source_absent")
    status = row.get("schema_status", "").lower().strip().replace(" ", "_")
    types = row.get("schema_types", "").strip()
    if not rows or not ("schema_types" in row or "schema_status" in row):
        status = "source_unavailable"
    elif status == "absent" and types:
        status = "not_evaluated"
    elif not status:
        status = "present" if types else "not_evaluated"
    elif status not in (
        "present",
        "absent",
        "invalid",
        "not_evaluated",
        "source_unavailable",
    ):
        status = "not_evaluated"
    out["schema_status"] = status
    return out


def score(page, cfg, points, enabled):
    p = page["position"]
    relevance = cfg["relevance"].get(page["url"], 1)
    result = {
        "expected_ctr": None,
        "estimated_incremental_clicks": None,
        "missed_clicks": None,
        "priority_score": None,
        "priority_rank": None,
        "business_relevance": relevance,
        "benchmark": cfg["benchmark"],
        "margin": cfg["margin"],
        "confidence": "insufficient",
    }
    if not enabled:
        reason = "disabled"
    elif page.get("screaming_frog_conflict") or page.get("canonical_state") in (
        "different",
        "unresolved",
    ):
        reason = "review page identity"
    elif page["gsc_conflict"]:
        reason = "ambiguous rows"
    elif page["ctr_conflict"]:
        reason = "review reported CTR"
    elif page["ctr_state"] != "derived" or page["position_state"] != "observed":
        reason = "incomplete or invalid evidence"
    elif page["impressions"] < cfg["min_impressions"]:
        reason = "low impressions"
    elif not cfg["min_position"] <= p <= cfg["max_position"]:
        reason = "position outside scope"
    else:
        reason = "eligible"
        base = expected(p, points)
        clicks = max(
            0, round((base - cfg["margin"]) * page["impressions"] - page["clicks"], 9)
        )
        result.update(
            expected_ctr=base,
            estimated_incremental_clicks=clicks,
            missed_clicks=clicks,
            priority_score=clicks * relevance,
            confidence="assumption dependent",
        )
    result["score_reason"] = reason
    return result
