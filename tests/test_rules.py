import unittest

from visibility.config import read_config
from visibility.domain import (
    analytics,
    anchors,
    crawl,
    expected,
    normalize,
    number,
    score,
    search,
)

URL = "https://shop.test/A"


class RuleTests(unittest.TestCase):
    def setUp(self):
        cfg = read_config()
        self.s = cfg["scoring"]
        self.points = anchors(self.s["curve"])
        self.site = cfg["site"]

    def estimate(self, rows):
        return score(
            dict(search(rows), url=URL, gsc_conflict=False), self.s, self.points, True
        )

    def test_continuous(self):
        for p, v in [
            (1, 0.3),
            (2, 0.2),
            (2.8, 0.16),
            (3, 0.15),
            (3.5, 0.1225),
            (4, 0.095),
            (5, 0.095),
            (5.01, 0.09465),
            (20, 0.015),
            (50, 0.006),
        ]:
            with self.subTest(p=p):
                self.assertAlmostEqual(expected(p, self.points), v)
        for p in (0, 0.99, None, 50.01):
            self.assertIsNone(expected(p, self.points))
        for n in range(100, 5001):
            self.assertIsNotNone(expected(n / 100, self.points))

    def test_invalid_curves(self):
        for curve in (
            {},
            {"1": 0.2, "3": 0.1},
            {"1-2": 0.2, 2: 0.1},
            {"2-1": 0.2},
            {"1": 1.1},
        ):
            with self.assertRaises(ValueError):
                anchors(curve)

    def test_eligibility(self):
        for p, i, ok in [
            ("1", "5", True),
            ("2", "4", False),
            ("20", "5", True),
            ("20.01", "5", False),
            ("0", "10", False),
            ("", "10", False),
        ]:
            result = self.estimate([{"position": p, "clicks": "0", "impressions": i}])
            self.assertEqual(result["score_reason"] == "eligible", ok)

    def test_relevance(self):
        row = {"position": "2", "clicks": "1", "impressions": "100"}
        self.s["relevance"][URL] = 2
        result = self.estimate([row])
        self.assertEqual(result["estimated_incremental_clicks"], 18.8)
        self.assertEqual(result["priority_score"], 37.6)
        self.assertEqual(self.estimate([dict(row, clicks="50")])["missed_clicks"], 0)

    def test_missingness(self):
        for row, state in [
            ({}, "unavailable"),
            ({"clicks": ""}, "missing"),
            ({"clicks": "oops"}, "invalid"),
            ({"clicks": "0"}, "observed"),
        ]:
            data = [dict(row, impressions="100", position="3")]
            out = search(data)
            self.assertEqual(out["clicks_state"], state)
            if state == "observed":
                self.assertEqual(out["ctr"], 0)
            else:
                self.assertIsNone(out["clicks"])
                self.assertIsNone(self.estimate(data)["missed_clicks"])
        self.assertEqual(search([])["clicks_state"], "source_absent")
        self.assertIsNone(search([{}, {}])["impressions"])

    def test_valid_weights_only(self):
        r = {"position": "4", "impressions": "100", "clicks": "1"}
        for other in [
            dict(r, position=""),
            dict(r, position="8", impressions=""),
            dict(r, position="8", impressions="0", clicks="0"),
        ]:
            self.assertEqual(search([r, other])["position"], 4)
        self.assertIsNone(self.estimate([r, dict(r, position="")])["missed_clicks"])
        self.assertEqual(
            search([r, dict(r, position="8", impressions="300")])["position"], 7
        )
        self.assertIsNone(search([dict(r, impressions="0")])["position"])

    def test_invalid_counts(self):
        for value in ["nan", "inf", "1.1", "-1", "2,3", "101"]:
            self.assertIsNone(
                self.estimate(
                    [{"clicks": value, "impressions": "100", "position": "2"}]
                )["missed_clicks"]
            )

    def test_units(self):
        for v in ["5,2 %", "0.052", "5.2%"]:
            self.assertAlmostEqual(number({"ctr": v}, "ctr")[0], 0.052)
        self.assertEqual(number({"clicks": "1,000"}, "clicks")[0], 1000)

    def test_ga4_overlap(self):
        a = {
            "users": "5",
            "avg_engagement_time": "10",
            "sessions": "1",
            "engaged_sessions": "1",
            "conversions": "2",
            "key_events": "3",
            "revenue": "2.5",
            "engagement_per_session": "10",
        }
        b = dict(a, sessions="3", engagement_per_session="30", avg_engagement_time="30")
        self.assertIsNone(analytics([a, b])["sessions"])
        out = analytics([a, b], True, "USD")
        for key, v in {
            "sessions": 4,
            "engaged_sessions": 2,
            "conversions": 4,
            "key_events": 6,
            "revenue": 5,
            "users": None,
            "avg_engagement_time": None,
            "engagement_per_session": 25,
            "engagement_rate": 0.5,
        }.items():
            self.assertEqual(out[key], v, key)
        self.assertIsNone(analytics([a, b], True)["revenue"])
        self.assertIsNone(
            analytics([a, dict(b, sessions="")], True)["engagement_per_session"]
        )

    def test_denominators(self):
        for s, e in [("0", "0"), ("0", "1"), ("2", "3"), ("", "1")]:
            self.assertIsNone(
                analytics([{"sessions": s, "engaged_sessions": e}])["engagement_rate"]
            )

    def test_schema(self):
        for row, v in [
            ({}, "source_unavailable"),
            ({"schema_types": ""}, "not_evaluated"),
            ({"schema_types": "Product"}, "present"),
            ({"schema_status": "invalid"}, "invalid"),
            ({"schema_status": "absent"}, "absent"),
            ({"schema_status": "absent", "schema_types": "Article"}, "not_evaluated"),
        ]:
            self.assertEqual(crawl([row])["schema_status"], v)

    def test_identity(self):
        self.site["base_url"] = "https://shop.test"
        for u, v in [
            ("/A", URL),
            ("https://SHOP.test/A?utm_source=x#foo", URL),
            ("//other.test/A", "https://other.test/A"),
            ("https://shop.test", "https://shop.test/"),
            (URL + "?id=1&utm_x=2", URL + "?id=1"),
        ]:
            self.assertEqual(normalize(u, self.site), v)
        for u in [
            "https://www.shop.test/A",
            "http://shop.test/A",
            URL + "/",
            URL + "?id=2",
            URL.lower(),
        ]:
            self.assertNotEqual(normalize(u, self.site), URL)
        self.site.update(
            force_https=True, strip_trailing_slash=True, strip_tracking=False
        )
        self.assertEqual(normalize("http://shop.test/A/", self.site), URL)
        self.assertEqual(normalize("/A?utm_x=1", self.site), URL + "?utm_x=1")

    def test_bad_urls(self):
        for u in [
            "",
            "bad",
            "bad url",
            "javascript:alert(0)",
            "http://",
            "http://x:abc",
            "https://user:secret@x",
            "/A",
            "https://a/%ZZ",
            "https://[bad",
        ]:
            with self.assertRaises(ValueError):
                normalize(u, self.site)

    def test_conflicting_rate(self):
        row = {"clicks": "1", "impressions": "100", "position": "2", "ctr": "10%"}
        self.assertEqual(search([row])["ctr"], 0.01)
        self.assertEqual(self.estimate([row])["score_reason"], "review reported CTR")
        self.assertIsNone(self.estimate([row])["missed_clicks"])
