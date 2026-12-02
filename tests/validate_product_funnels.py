"""Complete product funnel populations over the production semantic warehouse."""

import json
import os
import tempfile
import unittest
from datetime import datetime
from pathlib import Path
from urllib.parse import parse_qs, urlparse
from unittest.mock import patch

import duckdb

from validate_analytics import AnalyticsConfig, SidemanticAnalytics, ROOT, create_warehouse
from product_funnels import run


class ProductFunnels(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.temp = tempfile.TemporaryDirectory()
        directory = Path(cls.temp.name)
        warehouse = directory / "warehouse.duckdb"
        create_warehouse(warehouse)
        con = duckdb.connect(str(warehouse))

        def capture(uuid, actor, event, at, session=None, *, project="a", team=1, **props):
            at = datetime.fromisoformat(at)
            con.execute(
                """insert into events (uuid,team_id,api_key,distinct_id,event,created_at,timestamp,properties)
                values (?,?,?,?,?,?,?,?)""",
                [uuid, team, project, actor, event, at, at, json.dumps({"$session_id": session, **props})],
            )

        capture("anonymous-entry", "anon", "Open Pricing", "2025-06-01 23:00Z", "entry & / replay", market="US")
        capture("upgrade-click", "member", "Click Upgrade", "2025-06-02 00:00Z", "converted session", **{'offer/~."': "pro"})
        # Same event name repeats as step three. A replicated UUID is still a single event.
        con.execute("insert into events select * from events where uuid='upgrade-click' and api_key='a' and team_id=1")
        capture("next-click", "member", "Click Upgrade", "2025-06-02 01:00Z", "last + replay", **{'offer/~."': "pro"})
        capture("nested-recording", "member", "$snapshot_items", "2025-06-02 01:00Z", data={"metadata": {"sessionId": "last + replay"}})
        capture("foreign-team-recording", "member", "$snapshot", "2025-06-02 00:00Z", "converted session", team=2)
        capture("foreign-project-recording", "member", "$snapshot", "2025-06-02 00:00Z", "converted session", project="b")
        capture("before", "anon", "Click Upgrade", "2025-06-01 22:59Z", **{'offer/~."': "pro"})
        capture("wrong-property", "wrong-prop", "Open Pricing", "2025-06-01 22:00Z", "drop session", market="US")
        capture("wrong-property-click", "wrong-prop", "Click Upgrade", "2025-06-01 22:01Z", **{'offer/~."': "basic"})
        capture("wrong-team-click", "wrong-prop", "Click Upgrade", "2025-06-01 22:02Z", team=2, **{'offer/~."': "pro"})
        capture("wrong-project-click", "wrong-prop", "Click Upgrade", "2025-06-01 22:02Z", project="b", **{'offer/~."': "pro"})
        capture("wrong-project-entry", "foreign", "Open Pricing", "2025-06-01 22:02Z", project="b")
        capture("boundary-entry", "outside", "Open Pricing", "2025-06-03 00:00Z")
        capture("two-a", "ties", "Open Pricing", "2025-06-02 02:00Z", market="")
        capture("two-b", "ties", "Click Upgrade", "2025-06-02 02:00Z", **{'offer/~."': "pro"})
        capture("two-c", "ties", "Click Upgrade", "2025-06-02 02:00Z", **{'offer/~."': "pro"})
        capture("two-ordered-later", "ties", "Click Upgrade", "2025-06-02 02:01Z", "unused later", **{'offer/~."': "pro"})
        capture("exact-entry", "exact", "Open Pricing", "2025-06-02 03:00Z", market="US")
        capture("deadline", "exact", "Click Upgrade", "2025-06-03 03:00Z", "exact deadline", **{'offer/~."': "pro"})
        capture("legacy-recording", "exact deadline", "$snapshot", "2025-06-03 03:00Z")
        capture("subsequent-recording", "exact", "$snapshot", "2025-06-05 10:00Z", "another recording")
        capture("outside-deadline", "exact", "Click Upgrade", "2025-06-03 03:00:00.000001Z", **{'offer/~."': "pro"})
        capture("first-trial", "returning", "Open Pricing", "2025-06-01 00:00Z")
        capture("second-trial", "returning", "Open Pricing", "2025-06-02 01:00Z")
        capture("second-trial-click", "returning", "Click Upgrade", "2025-06-02 01:01Z", **{'offer/~."': "pro"})
        capture("pending-entry", "pending", "Open Pricing", "2025-06-02 23:00Z", market="US")
        capture("pending-click", "pending", "Click Upgrade", "2025-06-02 23:01Z", **{'offer/~."': "pro"})
        capture("pending-conversion", "pending", "Click Upgrade", "2025-06-02 23:02Z", **{'offer/~."': "pro"})
        capture("event-at-before-bounds", "late-created", "Open Pricing", "2025-07-01 23:30Z")
        con.execute("update events set created_at = '2025-07-02 01:00:00Z' where uuid = 'event-at-before-bounds'")
        capture("cross-bounds-completion", "late-created", "Click Upgrade", "2025-07-02 01:15Z", "cross-bounds")
        for index in range(105):
            person = f"person-{index:03}"
            capture(f"start-{index}", person, "Start Subscription", "2025-07-01 12:00Z", f"entry-{index}", market="US")
            if index < 102:
                capture(f"paid-{index}", person, "Subscribe", "2025-07-01 12:01Z", f"paid-{index}")
        capture(None, "legacy", "Tap", "2025-08-01 15:00Z")
        capture(None, "legacy", "Tap", "2025-08-01 15:00Z")
        capture("retry-same-uuid", "only-once", "Tap", "2025-08-01 15:00Z")
        con.execute("insert into events select * from events where uuid='retry-same-uuid'")
        con.close()
        cls.env = patch.dict(os.environ, {
            "POSTHOG_API_KEY": "a",
            "HOGFLARE_ANALYTICS_LOCAL_DATABASE": str(warehouse),
            "HOGFLARE_ANALYTICS_PREAGG_DATABASE": str(directory / "rollup.duckdb"),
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

    def funnel(self, **options):
        filtered = {"event": "Click Upgrade", "property_key": 'offer/~."', "property_value": "pro"}
        query = dict(
            operation="product_funnel", team_id=1,
            date_from="2025-06-01", date_to="2025-06-03", as_of="2025-06-03T03:00:00Z",
            definition=dict(steps=[dict(event="Open Pricing"), filtered, filtered], breakdown_property="market", window_hours=24),
        )
        return run(self.runner, {**query, **options})

    def test_ordered_maturing_people_and_entry_breakdown(self):
        result = self.funnel()
        self.assertEqual((result["entered"], result["converted"], result["pending"], result["conversion_rate"]), (5, 2, 1, .4))
        self.assertEqual([(step["reached"], step["dropped"]) for step in result["steps"]], [(5, 0), (3, 2), (2, 1)])
        self.assertEqual(result["latest_matching_at"], "2025-06-03T03:00:00+00:00")
        self.assertEqual(
            [(row["bucket"], row["entered"], row["converted"], row["pending"]) for row in result["series"]],
            [("2025-06-01", 3, 1, 0), ("2025-06-02", 2, 1, 1)],
        )
        self.assertEqual([(row["label"], row["entered"], row["pending"]) for row in result["breakdowns"]],
                         [("US", 3, 1), ("(empty value)", 1, 0), ("(missing)", 1, 0)])
        fixed = dict(panel="contributors", as_of=result["as_of"])
        linked = self.funnel(**fixed, step=3, cohort="reached", bucket="2025-06-01")["contributors"][0]
        self.assertEqual((linked["identity_id"], linked["distinct_id"], linked["session_id"]), ("p1", "member", "last + replay"))
        link = urlparse(linked["replay_url"])
        self.assertEqual((link.path, parse_qs(link.query)), ("/replay", {
            "session_id": ["last + replay"], "event_at": ["2025-06-02T01:00:00+00:00"],
        }))
        wrong_scope = self.funnel(**fixed, step=2, cohort="reached", bucket="2025-06-01")["contributors"][0]
        self.assertEqual((wrong_scope["session_id"], wrong_scope["replay_url"]), ("converted session", None))
        dropped = self.funnel(**fixed, step=3, cohort="dropped", breakdown_value=result["breakdowns"][0]["value"])
        self.assertEqual([(row["distinct_id"], row["session_id"]) for row in dropped["contributors"]], [("exact", "exact deadline")])
        self.assertIn("session_id=exact+deadline", dropped["contributors"][0]["replay_url"])
        ties = self.funnel(**fixed, step=3, bucket="2025-06-02")["contributors"][0]
        self.assertEqual((ties["distinct_id"], ties["created_at"], ties["replay_url"]), ("ties", "2025-06-02T02:00:00+00:00", None))
        later = self.funnel(as_of="2025-06-04T00:00Z")
        self.assertEqual((later["entered"], later["converted"], later["pending"]), (6, 3, 0))

    def test_saved_dropoff_filters_retention_and_pages_recordings_across_sessions(self):
        source = {
            "definition": {"steps": [{"event": "Open Pricing"}, {"event": "Click Upgrade"}, {"event": "Click Upgrade"}],
                           "window_hours": 24, "breakdown_property": "market"},
            "date_from": "2025-06-01", "date_to": "2025-06-03", "as_of": "2025-06-03T03:00:00Z",
            "step": 3, "cohort": "dropped", "bucket": "2025-06-02", "breakdown_value": self.funnel()["breakdowns"][0]["value"],
        }
        retention = dict(operation="product_retention", definition={"start_event": "Open Pricing",
            "return_event": "Click Upgrade", "period": "day", "horizon": 2, "cohort_id": "saved"},
            team_id=1, date_from="2025-06-01", date_to="2025-06-04", as_of="2025-06-10", cohort_source=source)
        summary = self.runner.run(retention)["groups"][0]
        self.assertEqual(summary["cohort_size"], 1)
        contributors = self.runner.run({**retention, "panel":"contributors", "cohort_date":"2025-06-02", "period_index":1})
        self.assertEqual([r["identity_id"] for r in contributors["contributors"]], ["exact"])
        first = self.funnel(panel="cohort_recordings", source=source, limit=1)
        self.assertEqual(first["recordings"][0]["session_id"], "another recording")
        self.assertEqual(first["next_cursor"]["after_session"], "another recording")
        second = self.funnel(panel="cohort_recordings", source=source, limit=1, **first["next_cursor"])
        self.assertEqual(second["recordings"][0]["session_id"], "exact deadline")
        self.assertEqual(second["recordings"][0]["event_at"], "2025-06-03T03:00:00+00:00")
        self.assertIsNone(second["next_cursor"])
        invalid = self.runner.run({**retention, "cohort_source": None})
        self.assertIn("validation_error", invalid)
        # An empty or erased population must never fall back to the whole project.
        empty = {**source, "breakdown_value": "0" * 64}
        self.assertEqual(self.runner.run({**retention, "cohort_source": empty})["groups"][0]["cohort_size"], 0)

    def test_saved_dropoff_includes_people_beyond_the_contributor_page(self):
        source = {"definition":{"steps":[{"event":"Start Subscription"},{"event":"Never completed"}]},
                  "date_from":"2025-07-01","date_to":"2025-07-02","as_of":"2025-07-04","step":2,"cohort":"dropped"}
        query = dict(operation="product_retention", definition={"start_event":"Start Subscription",
            "return_event":"Subscribe","period":"day","horizon":1,"cohort_id":"all-drops"}, team_id=1,
            date_from="2025-07-01", date_to="2025-07-02", as_of="2025-07-04", cohort_source=source)
        group = self.runner.run(query)["groups"][0]
        self.assertEqual((group["cohort_size"], group["curve"][0]["retained"]), (105, 102))
        reached = {**source, "cohort":"reached", "step":1}
        self.assertEqual(self.runner.run({**query, "cohort_source":reached})["groups"][0], group)

    def test_whole_population_counts_and_stable_contributor_pages(self):
        query = dict(date_from="2025-07-01", date_to="2025-07-02", as_of="2025-07-04",
                     definition=dict(steps=[dict(event="Start Subscription"), dict(event="Subscribe")]))
        summary = self.funnel(**query)
        self.assertEqual((summary["entered"], summary["converted"], summary["pending"]), (105, 102, 0))
        first = self.funnel(**query, panel="contributors", step=2, cohort="reached", limit="100")
        second = self.funnel(**query, panel="contributors", step=2, cohort="reached", limit="100", offset=first["next_offset"])
        self.assertEqual((first["total"], first["next_offset"], len(first["contributors"])), (102, 100, 100))
        self.assertEqual((second["total"], second["next_offset"], len(second["contributors"])), (102, None, 2))
        self.assertEqual([row["distinct_id"] for row in [*first["contributors"], *second["contributors"]]],
                         [f"person-{i:03}" for i in range(102)])
        dropped = self.funnel(**query, panel="contributors", step=2, cohort="dropped")
        self.assertEqual([row["session_id"] for row in dropped["contributors"]], ["entry-102", "entry-103", "entry-104"])
        outside = self.funnel(**query, panel="contributors", step=2, offset=103)
        self.assertEqual((outside["total"], outside["contributors"], outside["next_offset"]), (102, [], None))

    def test_event_time_and_completion_after_range_follow_utc_bucket(self):
        query = dict(date_from="2025-07-01T16:15:00-07:00", date_to="2025-07-01T17:00:00-07:00", as_of="2025-07-04",
                     definition=dict(steps=[dict(event="Open Pricing"), dict(event="Click Upgrade")], granularity="week"))
        summary = self.funnel(**query, panel="saved_result")
        self.assertEqual((summary["entered"], summary["converted"], summary["latest_matching_at"]), (1, 1, "2025-07-02T01:15:00+00:00"))
        self.assertEqual([row["bucket"] for row in summary["series"]], ["2025-06-30"])
        self.assertEqual(self.funnel(**query, panel="contributors", step=2, bucket="2025-06-30")["total"], 1)

    def test_validation_and_empty_series(self):
        definition = dict(steps=[dict(event="absent"), dict(event="next")], granularity="month")
        normalized = self.funnel(panel="validate", definition=definition)
        self.assertEqual(normalized, {"definition": {**definition, "window_hours": 24}})
        result = self.funnel(definition=definition, date_from="2025-01-02", date_to="2025-03-01")
        self.assertEqual(result["series"], [dict(bucket=month, entered=0, converted=0, pending=0, conversion_rate=None)
                                            for month in ["2025-01-01", "2025-02-01"]])
        self.assertIsNone(result["latest_matching_at"])
        for invalid in [
            dict(definition={**definition, "steps": [dict(event="a")]}, panel="validate"),
            dict(definition={**definition, "window_hours": True}, panel="validate"),
            dict(definition={**definition, "steps": [dict(event="a", property_key="plan"), dict(event="b")]}, panel="validate"),
            dict(date_from="2000-01-01", date_to="2025-06-03"),
            dict(date_from="2000-01-01", date_to="2025-06-03", panel="validate"),
            dict(panel="contributors", step=1, cohort="dropped"),
            dict(panel="contributors", step=2, limit=101),
            dict(panel="contributors", step=2, breakdown_value="invalid"),
            dict(panel="contributors", step=2, bucket="2025-06-01T01:00Z"),
        ]:
            with self.subTest(invalid=invalid), self.assertRaises(ValueError):
                self.funnel(**invalid)

    def test_repeated_legacy_occurrences_are_preserved(self):
        query = dict(date_from="2025-08-01", date_to="2025-08-02", as_of="2025-08-03",
                     definition=dict(steps=[dict(event="Tap"), dict(event="Tap")]))
        result = self.funnel(**query)
        self.assertEqual((result["entered"], result["converted"]), (2, 1))
        reached = self.funnel(**query, panel="contributors", step=2)
        self.assertEqual([row["distinct_id"] for row in reached["contributors"]], ["legacy"])


if __name__ == "__main__":
    unittest.main()
