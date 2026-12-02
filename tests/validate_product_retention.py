"""Retention regressions against the pinned warehouse runner and real DuckDB."""

import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import duckdb
from validate_analytics import ROOT, AnalyticsConfig, SidemanticAnalytics, create_warehouse
from product_retention import run


SEGMENT = "pricing.tier/~"
DEFINITION = {
    "start_event": "Start", "return_event": "Return", "period": "day",
    "horizon": 3, "segment_property": SEGMENT,
}


def seed(path):
    create_warehouse(path)
    with duckdb.connect(str(path)) as con:
        con.execute("set timezone='UTC'")
        def event(name, actor, when, *, uuid=None, session=None, properties=None,
                  team=1, project="a", occurred=None):
            data = dict(properties or {})
            if session:
                data["$session_id"] = session
            con.execute("""
                insert into events (uuid,team_id,api_key,distinct_id,event,created_at,timestamp,properties)
                values (?,?,?,?,?,?,?,?)
                """, [uuid, team, project, actor, name, when, occurred, json.dumps(data)])

        event("Start", "anon", "2025-01-02 10:00", uuid="start-id", session="start-capture",
              properties={SEGMENT: "pro"})
        event("Start", "anon", "2025-01-08 10:00", uuid="start-id",
              occurred="2025-01-01 10:00", properties={SEGMENT: "retry"})
        event("Return", "member", "2025-01-02 09:00", session="too-early")
        event("Return", "member", "2025-01-02 10:00", session="same-time")
        event("Return", "member", "2025-01-02 11:20", uuid="return-id", session="return-capture")
        event("Return", "member", "2025-01-08 11:30", uuid="return-id",
              occurred="2025-01-03 01:00", session="retry-capture")
        event("Return", "member", "2025-01-04 09:00")
        event("Return", "anon", "2025-01-04 10:00", session="repeat")
        event("$snapshot", "anon", "2025-01-02 10:01", session="start-capture")
        event("$snapshot_items", "member", "2025-01-02 11:21",
              properties={"data": {"metadata": {"sessionId": "return-capture"}}})
        event("Start", "existing", "2024-12-15", properties={SEGMENT: "before"})
        event("Start", "existing", "2025-01-02 17:00", properties={SEGMENT: "pro"})
        event("Return", "existing", "2025-01-02 18:00")
        event("Start", "legacy", "2025-01-02 13:00", properties={SEGMENT: "free"})
        event("Return", "legacy", "2025-01-03 00:00", session="unrecorded")
        event("$snapshot", "legacy", "2025-01-03 00:01", session="unrecorded", team=2)
        event("Start", "unique", "2025-01-05 13:00", properties={SEGMENT: None})
        event("Return", "unique", "2025-01-06 01:00")
        event("Start", "today", "2025-01-06 01:00")
        event("Return", "today", "2025-01-06 01:01")
        event("Start", "wrong-team", "2025-01-02 12:00", team=2)
        event("Start", "wrong-project", "2025-01-02 12:00", project="b")
        event("Start", "won't run", "2025-01-02 12:00", project="a", team=None)
        for team, project in [(2, "a"), (1, "b")]:
            event("Return", "member", "2025-01-03 10:00", team=team, project=project)

        event("Heartbeat", "same", "2025-01-05 23:00", uuid="heartbeat1")
        event("Heartbeat", "same", "2025-01-05 23:00", uuid="heartbeat2")
        event("Heartbeat", "same", "2025-01-06 00:00", uuid="heartbeat3")
        event("Collision Start", "anon", "2025-01-02 01:00")
        event("Collision Start", "p1", "2025-01-02 02:00")
        event("Collision Return", "member", "2025-01-02 03:00")
        for i in range(51):
            actor = f"bulk-{i:02}"
            event("Bulk Start", actor, "2025-01-02 01:00", properties={SEGMENT: str(i)})
            event("Bulk Return", actor, "2025-01-03 01:00")


class ProductRetentionTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.temp = tempfile.TemporaryDirectory()
        directory = Path(cls.temp.name)
        warehouse = directory / "warehouse.duckdb"
        seed(warehouse)
        cls.env = patch.dict(os.environ, {
            "POSTHOG_API_KEY": "a",
            "HOGFLARE_ANALYTICS_LOCAL_DATABASE": str(warehouse),
            "HOGFLARE_ANALYTICS_PREAGG_DATABASE": str(directory / "cache.duckdb"),
            "HOGFLARE_ANALYTICS_EVENTS_TABLE": "events",
            "HOGFLARE_ANALYTICS_PERSONS_TABLE": "persons",
            "HOGFLARE_ANALYTICS_MODEL_DIR": str(ROOT / "models"),
            "HOGFLARE_ANALYTICS_PREAGG": "0",
        })
        cls.env.start()
        cls.runner = SidemanticAnalytics(AnalyticsConfig.from_env())

    @classmethod
    def tearDownClass(cls):
        cls.runner.layer.adapter.raw_connection.close()
        cls.env.stop()
        cls.temp.cleanup()

    def query(self, **overrides):
        query = {
            "operation": "product_retention", "team_id": 1, "definition": DEFINITION,
            "date_from": "2025-01-01", "date_to": "2025-01-07",
            "as_of": "2025-01-06T12:00:00Z",
            **overrides,
        }
        return run(self.runner, query)

    def test_maturity_counts_and_weighted_curve(self):
        result = self.query()
        self.assertEqual(result["latest_matching_at"], "2025-01-06T01:00:00+00:00")
        all_people = result["groups"][0]
        self.assertEqual(all_people["cohort_size"], 4)
        rows = all_people["cohorts"]
        self.assertEqual([(row["date"], row["size"]) for row in rows], [
            ("2025-01-01", 0), ("2025-01-02", 2), ("2025-01-03", 0), ("2025-01-04", 0),
            ("2025-01-05", 1), ("2025-01-06", 1),
        ])
        self.assertEqual([(cell["retained"], cell["eligible"]) for cell in rows[1]["cells"]],
                         [(1, 2), (1, 2), (1, 2), (0, 2)])
        self.assertEqual(rows[-1]["cells"][0], {
            "period": 0, "mature": False, "retained": None, "eligible": 0, "rate": None,
        })
        self.assertEqual(rows[0]["cells"][0]["rate"], None)
        self.assertEqual(rows[4]["cells"][0]["rate"], 0)
        self.assertEqual([(point["retained"], point["eligible"]) for point in all_people["curve"]],
                         [(1, 3), (1, 2), (1, 2), (0, 2)])
        self.assertEqual({group["label"]: group["cohort_size"] for group in result["groups"]},
                         {"All people": 4, "pro": 1, "free": 1, "Missing property": 2})

    def test_saved_cohort_distinguishes_person_ids_from_anonymous_distinct_ids(self):
        definition = {"start_event": "Collision Start", "return_event": "Collision Return",
                      "period": "day", "horizon": 1, "cohort_id": "source"}
        source = {"definition": {"steps": [{"event": "Collision Start"}, {"event": "Collision Return"}]},
                  "date_from": "2025-01-01", "date_to": "2025-01-04", "as_of": "2025-01-06",
                  "step": 2, "cohort": "dropped"}
        dropped = self.query(definition=definition, cohort_source=source)["groups"][0]
        linked = self.query(definition=definition, cohort_source={**source, "cohort":"reached"})["groups"][0]
        self.assertEqual((dropped["cohort_size"], dropped["curve"][0]["retained"]), (1, 0))
        self.assertEqual((linked["cohort_size"], linked["curve"][0]["retained"]), (1, 1))

    def test_same_event_week_starts_monday_and_follows_after_cohort_range(self):
        definition = {"start_event": "Heartbeat", "return_event": "Heartbeat", "period": "week", "horizon": 2}
        result = self.query(definition=definition, date_from="2025-01-05T22:55:00Z",
                            date_to="2025-01-05T23:05:00Z", as_of="2025-01-13")
        groups = result["groups"]
        self.assertEqual(len(groups), 1)
        cohort = groups[0]["cohorts"][0]
        self.assertEqual(cohort["date"], "2024-12-30")
        self.assertEqual(cohort["size"], 1)
        self.assertEqual([(cell["mature"], cell["rate"]) for cell in cohort["cells"]],
                         [(True, 0), (True, 1), (False, None)])

    def test_anonymous_id_can_equal_another_person_id(self):
        definition = {**DEFINITION, "start_event": "Collision Start", "return_event": "Collision Return"}
        point = self.query(definition=definition)["groups"][0]["cohorts"][1]["cells"][0]
        self.assertEqual((point["retained"], point["eligible"]), (1, 2))

    def test_exact_ranked_contributors_and_recording_evidence(self):
        pro = next(group["id"] for group in self.query()["groups"] if group["label"] == "pro")
        result = self.query(panel="contributors", cohort_date="2025-01-02", period_index="0", group_id=pro)
        self.assertFalse(result["has_more"])
        self.assertEqual(result["contributors"], [{
            "identity_id": "p1",
            "start": {"distinct_id": "anon", "session_id": "start-capture",
                      "created_at": "2025-01-02T10:00:00+00:00", "event": "Start", "has_replay": True},
            "return": {"distinct_id": "member", "session_id": "return-capture",
                       "created_at": "2025-01-02T11:20:00+00:00", "event": "Return", "has_replay": True},
        }])
        returns = self.query(panel="contributors", cohort_date="2025-01-02", period_index=1)
        self.assertEqual([row["identity_id"] for row in returns["contributors"]], ["legacy"])
        self.assertFalse(returns["contributors"][0]["return"]["has_replay"])
        immature = self.query(panel="contributors", cohort_date="2025-01-05", period_index=1)
        self.assertEqual(immature, {"contributors": [], "has_more": False})

    def test_segments_and_drilldown_pagination_reconcile_with_summary(self):
        definition = {**DEFINITION, "start_event": "Bulk Start", "return_event": "Bulk Return"}
        result = self.query(definition=definition)
        self.assertEqual(len(result["groups"]), 10)
        self.assertEqual(sum(group["cohort_size"] for group in result["groups"][1:]), 51)
        other = next(group for group in result["groups"] if group["id"] == "other")
        self.assertEqual(other["cohort_size"], 43)
        query = {"definition": definition, "panel": "contributors", "cohort_date": "2025-01-02", "period_index": 1}
        first = self.query(**query)
        second = self.query(**query, offset="50")
        self.assertTrue(first["has_more"])
        self.assertFalse(second["has_more"])
        self.assertEqual(len(first["contributors"]), 50)
        self.assertEqual([row["identity_id"] for row in second["contributors"]], ["bulk-50"])
        self.assertEqual(len(self.query(**query, group_id="other")["contributors"]), 43)

    def test_validation_future_cohorts_and_exact_team(self):
        empty = self.query(date_from="2025-01-07", date_to="2025-01-08")
        self.assertIsNone(empty["latest_matching_at"])
        self.assertEqual(empty["groups"][0]["cohort_size"], 0)
        self.assertEqual(self.query(team_id=None)["groups"][0]["cohort_size"], 1)
        for over in (
            {"date_from": "2020-01-01"},
            {"date_to": "2025-01-01"},
            {"definition": {**DEFINITION, "horizon": True}},
            {"panel": "contributors", "cohort_date": "2025-01-02", "period_index": -1},
            {"panel": "contributors", "cohort_date": "2025-01-02", "period_index": 0, "group_id": "unknown"},
        ):
            with self.subTest(over=over), self.assertRaises(ValueError):
                self.query(**over)
        checked = run(None, {"panel": "validate", "definition": {**DEFINITION, "start_event": " Start "}})
        self.assertEqual(checked, {"definition": DEFINITION})

    def test_save_validation_uses_the_retention_result_range_limits(self):
        for period, date_to, over_limit, maximum in (
            ("day", "2025-01-01", "2025-01-02", 366),
            ("week", "2025-12-29", "2025-12-30", 104),
        ):
            with self.subTest(period=period):
                definition = {**DEFINITION, "period": period}
                query = {"panel": "validate", "definition": definition, "date_from": "2024-01-01"}
                self.assertEqual(run(None, {**query, "date_to": date_to}), {"definition": definition})
                with self.assertRaisesRegex(ValueError, f"at most {maximum} {period} cohorts"):
                    run(None, {**query, "date_to": over_limit})
                with self.assertRaisesRegex(ValueError, "date_from must be before date_to"):
                    run(None, {**query, "date_to": "2024-01-01"})
                with self.assertRaisesRegex(ValueError, "date_to must be an ISO timestamp"):
                    run(None, query)


if __name__ == "__main__":
    unittest.main()
