"""Integration tests for the chart bridge using its pinned SQLCtx/DuckDB runtime."""

import json
import os
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import duckdb

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
from product_analytics_sidemantic import AnalyticsConfig, SidemanticAnalytics  # noqa: E402


def create_warehouse(path):
    connection = duckdb.connect(str(path))
    connection.execute("set timezone='UTC'")
    types = {
        "string": "varchar",
        "int64": "bigint",
        "json": "json",
        "timestamp": "timestamptz",
        "list": "varchar[]",
    }
    for table in ("events", "persons"):
        schema = json.loads((ROOT / "scripts" / f"{table}-pipeline-schema.json").read_text())
        columns = [f"{field['name']} {types[field['type']]}" for field in schema["fields"]]
        connection.execute(f"create table {table} ({', '.join(columns)})")
    connection.execute("""
        insert into persons (team_id, api_key, person_id, distinct_ids, canonical_distinct_id, updated_at, version)
        values (1, 'a', 'p1', ['anon','member'], 'member','2025-01-04',1),
               (2, 'b', 'other', ['anon'], 'other','2025-02-04',1)
    """)
    events = [
        ("previous", "a", "member", "signup", "2024-12-31 12:00", "old", "pro"),
        ("start", "a", "anon", "$pageview", "2025-01-02 12:00", "s1", "pro"),
        ("interaction", "a", "member", "$autocapture", "2025-01-02 12:01", "s1", "pro"),
        ("conversion", "a", "member", "signup", "2025-01-04 12:00", "s2", "pro"),
        ("again", "a", "anon", "signup", "2025-01-04 12:03", "s2", "pro"),
        ("unrelated", "a", "different", "$pageview", "2025-01-04 13:03", "s3", "free"),
        ("other", "b", "anon", "signup", "2025-01-04 12:03", "s3", "pro"),
    ]
    for uuid, project, actor, event, stamp, session, plan in events:
        connection.execute(
            """
            insert into events (uuid,team_id,api_key,distinct_id,event,created_at,properties)
            values (?, ?, ?, ?, ?, ?, ?)
        """,
            [
                uuid,
                1 if project == "a" else 2,
                project,
                actor,
                event,
                stamp,
                json.dumps({"$session_id": session, "pricing.tier": plan}),
            ],
        )
    connection.execute("insert into events select * from events where uuid='conversion'")
    connection.execute("""update events set properties=json_merge_patch(properties, '{"$is_identified": true}'),
        extra='{"hogflare_person_identified": false}' where uuid='start'""")
    connection.execute(
        """update events set extra='{"hogflare_person_identified": true}' where uuid='conversion'"""
    )
    connection.execute("""
        insert into events (uuid,team_id,api_key,distinct_id,event,created_at)
        values (null,1,'a','member','legacy','2025-03-01'),
               (null,1,'a','member','legacy','2025-03-01'),
               ('active',1,'a','member','checkout','2025-02-01 10:00'),
               ('system',1,'a','member','$snapshot','2025-02-01 18:00'),
               ('fresh',1,'a','today','signup',current_date)
    """)
    connection.execute("""
        insert into events (uuid,team_id,api_key,distinct_id,event,created_at,properties)
        values ('enter',1,'a','anon','opened','2025-05-01 23:57','{"$session_id":"overnight","$pathname":"/entry"}'),
               ('buy',1,'a','member','paid','2025-05-02 00:03','{"$session_id":"overnight","$current_url":"/pay_now"}'),
               ('leave',1,'a','member','closed','2025-05-02 00:05','{"$session_id":"overnight"}')
    """)
    connection.close()


class AnalyticsTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.temp = tempfile.TemporaryDirectory()
        directory = Path(cls.temp.name)
        warehouse = directory / "seed.duckdb"
        create_warehouse(warehouse)
        cls.env = patch.dict(
            os.environ,
            {
                "POSTHOG_API_KEY": "a",
                "HOGFLARE_ANALYTICS_LOCAL_DATABASE": str(warehouse),
                "HOGFLARE_ANALYTICS_PREAGG_DATABASE": str(directory / "cache.duckdb"),
                "HOGFLARE_ANALYTICS_EVENTS_TABLE": "events",
                "HOGFLARE_ANALYTICS_PERSONS_TABLE": "persons",
                "HOGFLARE_ANALYTICS_MODEL_DIR": str(ROOT / "models"),
                "HOGFLARE_ANALYTICS_PREAGG": "0",
            },
        )
        cls.env.start()
        cls.runner = SidemanticAnalytics(AnalyticsConfig.from_env())

    @classmethod
    def tearDownClass(cls):
        cls.runner.layer.adapter.raw_connection.close()
        cls.env.stop()
        cls.temp.cleanup()

    def test_alert_values_use_exact_filtered_scalar_and_independent_source(self):
        as_of = "2025-02-01T20:00:00Z"
        result = self.runner.run({"operation": "insight_alert_source", "api_key": "a", "as_of": as_of})
        self.assertEqual(result["latest_ingested_at"], "2025-02-01T18:00:00+00:00")
        self.assertEqual(self.runner.run({"operation": "insight_alert_source", "as_of": as_of, "team_id": 1}), result)
        self.assertIsNone(self.runner.run({"operation": "insight_alert_source", "as_of": as_of, "team_id": 2})["latest_ingested_at"])
        self.assertIsNone(self.runner.run({"operation": "insight_alert_source", "as_of": "2020-01-01"})["latest_ingested_at"])
        with self.assertRaisesRegex(ValueError, "query project"):
            self.runner.run({"operation": "insight_alert_source", "api_key": "b", "as_of": as_of})

        value = {
            "operation": "insight_alert_value", "api_key": "a", "metric": "events.unique_users",
            "date_from": "2025-01-01", "date_to": "2025-01-05", "property_key": "pricing.tier",
            "property_value": "pro", "granularity": "day",
        }
        self.assertEqual(self.runner.run(value), {"value": 1})
        self.assertEqual(self.runner.run({**value, "event_name": "missing"}), {"value": 0})
        self.assertEqual(self.runner.run({**value, "metric": "sessions.average_session_seconds", "event_name": "missing"}), {"value": None})
        with self.assertRaisesRegex(ValueError, "ordered, bounded window"):
            self.runner.run({**value, "date_from": None})

    def charts(self, **opts):
        return self.runner.run(dict(date_from="2025-01-02T00:00:00Z", date_to="2025-01-05T00:00:00Z", **opts))

    def test_identity_and_project(self):
        rows = self.charts(panel="summary")["summary"]
        self.assertEqual(next(r["value"] for r in rows if r["semantic_ref"] == "events.unique_users"), 2)
        with self.assertRaises(ValueError):
            self.charts(api_key="b")

    def test_comparison_and_empty_buckets(self):
        result = self.charts(panel="series", event_name="signup", compare_previous=True)
        self.assertEqual([p["focused_value"] for p in result["series"]], [0, 0, 2])
        self.assertEqual([p["previous_value"] for p in result["series"]], [0, 1, 0])

    def test_callable_insight_limits_breakdown_and_freshness_to_saved_filters(self):
        query = dict(panel="saved_result", dimension="events.event_type", compare_previous=True,
                     semantic_filters=json.dumps({"events.event_type": ["signup"]}))
        with patch.object(self.runner, "_rows", wraps=self.runner._rows) as rows:
            result = self.charts(**query)
        # Both periods query their selected metric without collecting the reviewer's context metrics.
        self.assertTrue(all(call.kwargs["metrics"] == ["events.capture_events"] for call in rows.call_args_list))
        self.assertEqual([p["focused_value"] for p in result["series"]], [0, 0, 2])
        self.assertEqual([p["previous_value"] for p in result["series"]], [0, 1, 0])
        self.assertEqual(result["latest_matching_at"], "2025-01-04T12:03:00+00:00")
        self.assertEqual([r["label"] for r in result["breakdowns"][0]["rows"]], ["signup"])
        empty = self.charts(**query, event_name="never")
        self.assertIsNone(empty["latest_matching_at"])

    def test_callable_freshness_uses_contributors_to_selected_metric(self):
        for metric in ["events.capture_events", "events.unique_users"]:
            query = {"panel": "saved_result", "metric": metric, "date_from": "2025-02-01", "date_to": "2025-02-02"}
            mixed = self.runner.run(query)
            self.assertEqual(mixed["series"][0]["focused_value"], 1)
            self.assertEqual(mixed["latest_matching_at"], "2025-02-01T10:00:00+00:00")
            system_only = self.runner.run({**query, "event_name": "$snapshot"})
            self.assertEqual(system_only["series"][0]["focused_value"], 0)
            self.assertIsNone(system_only["latest_matching_at"])

    def test_zoned_warehouse_hourly_series(self):
        rows = self.runner.run(
            {
                "panel": "series",
                "granularity": "hour",
                "event_name": "signup",
                "date_from": "2025-01-04T03:00:00-08:00",
                "date_to": "2025-01-04T06:00:00-08:00",
            }
        )["series"]
        self.assertEqual(
            [(r["bucket"], r["focused_value"]) for r in rows],
            [("2025-01-04T11:00:00", 0), ("2025-01-04T12:00:00", 2), ("2025-01-04T13:00:00", 0)],
        )

    def test_property_and_session_filters(self):
        result = self.charts(
            event_name="signup",
            property_key="pricing.tier",
            property_value="pro",
            breakdown_property="pricing.tier",
        )
        by_ref = {r["semantic_ref"]: r["value"] for r in result["summary"]}
        self.assertEqual(by_ref["sessions.session_count"], 1)
        self.assertEqual(by_ref["sessions.average_session_seconds"], 180)
        self.assertEqual(by_ref["events.unique_users"], 1)
        focus = next(row for row in result["breakdowns"] if row["dimension"] == "property:pricing.tier")
        self.assertEqual([(r["label"], r["value"]) for r in focus["rows"]], [("pro", 2)])
        people = self.charts(
            panel="contributors",
            event_name="signup",
            metric="events.unique_users",
            breakdown_property="pricing.tier",
            breakdown_value="pro",
        )["contributors"]
        self.assertEqual([(r["identity_id"], r["session_id"]) for r in people], [("p1", "s2")])
        semantic = self.charts(
            panel="summary", semantic_filters=json.dumps({"events.event_type": ["signup"]})
        )
        self.assertEqual(
            next(row["value"] for row in semantic["summary"] if row["metric"] == "session_count"), 1
        )

    def test_retention_and_bounce(self):
        con = self.runner.layer.adapter.raw_connection
        events = self.runner.base_sql["events"]
        by_event = dict(
            con.execute(
                f"select uuid,is_identified from ({events}) e where uuid in ('start','conversion')"
            ).fetchall()
        )
        self.assertEqual(by_event, {"start": False, "conversion": True})
        sessions = self.runner.base_sql["sessions"]
        self.assertEqual(
            con.execute(
                f"select count(*) from ({sessions}) s where pageview_count = 1 and autocapture_count = 0 and duration_seconds < 10"
            ).fetchone(),
            (1,),
        )
        retention = self.runner.base_sql["first_event_retention"]
        self.assertEqual(
            con.execute(
                f"select sum(cohort_size), sum(active_users) from ({retention}) r where period_day=30"
            ).fetchone(),
            (2, 0),
        )
        self.assertEqual(
            con.execute(f"select period_day from ({retention}) r where cohort_day=current_date").fetchall(),
            [(0,)],
        )

    def test_retry_and_legacy_ids(self):
        for event, expected in (("signup", 4), ("legacy", 2)):
            summary = self.runner.run({"panel": "summary", "event_name": event})["summary"]
            self.assertEqual(next(r["value"] for r in summary if r["metric"] == "capture_events"), expected)

    def test_session_bucket_keeps_original_event_window(self):
        query = {
            "date_from": "2025-05-01",
            "date_to": "2025-05-04",
            "event_name": "paid",
            "url": "/pay_now",
            "distinct_id": "member",
            "metric": "sessions.session_count",
        }
        series = self.runner.run({**query, "panel": "series"})["series"]
        self.assertEqual([day["focused_value"] for day in series], [1, 0, 0])
        contributors = self.runner.run(
            {**query, "panel": "contributors", "bucket_from": "2025-05-01", "bucket_to": "2025-05-02"}
        )
        self.assertEqual([r["session_id"] for r in contributors["contributors"]], ["overnight"])
        entry_filter = {"sessions.landing_path": ["/entry"]}
        rows = self.runner.run(
            {
                **query,
                "panel": "contributors",
                "metric": "events.capture_events",
                "semantic_filters": json.dumps(entry_filter),
            }
        )["contributors"]
        self.assertEqual([(r["event"], r["session_id"]) for r in rows], [("paid", "overnight")])

    def test_preaggregations_are_project_bound(self):
        with patch.dict(os.environ, {"HOGFLARE_ANALYTICS_PREAGG": "1", "POSTHOG_API_KEY": "b"}):
            other = SidemanticAnalytics(AnalyticsConfig.from_env())
            try:
                self.assertNotEqual(other.config.preagg_database, self.runner.config.preagg_database)
                rows = other.run({"panel": "summary"})["summary"]
                self.assertEqual(next(r["value"] for r in rows if r["metric"] == "capture_events"), 1)
                series = other.run({"panel": "series", "date_from": "2025-01-04", "date_to": "2025-01-05"})[
                    "series"
                ]
                self.assertEqual([r["focused_value"] for r in series], [1])
            finally:
                other.layer.adapter.raw_connection.close()


if __name__ == "__main__":
    unittest.main()
