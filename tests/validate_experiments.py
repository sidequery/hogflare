"""Exercise the project-scoped experiment endpoint through pinned SQLCtx/DuckDB."""

from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import duckdb

from validate_analytics import AnalyticsConfig, ROOT, SidemanticAnalytics, create_warehouse


class ExperimentResults(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        path = Path(folder.name)
        self.warehouse = path / "warehouse.duckdb"
        create_warehouse(self.warehouse)
        self.env = patch.dict(os.environ, {
            "POSTHOG_API_KEY": "a",
            "HOGFLARE_ANALYTICS_LOCAL_DATABASE": str(self.warehouse),
            "HOGFLARE_ANALYTICS_PREAGG_DATABASE": str(path / "cache.duckdb"),
            "HOGFLARE_ANALYTICS_MODEL_DIR": str(ROOT / "models"),
            "HOGFLARE_ANALYTICS_PREAGG": "0",
        })
        self.env.start()
        self.addCleanup(self.env.stop)
        self.start = datetime(2025, 6, 10, tzinfo=timezone.utc)
        self.events = []
        self.arms = [
            {"variant": "control", "basis_points": 5000},
            {"variant": "new", "basis_points": 5000},
        ]

    def add(self, actor, event, minutes, *, project="a", team=1, session=None, properties=None):
        self.events.append([
            str(len(self.events)), team, project, actor, event, self.start + timedelta(minutes=minutes),
            json.dumps({"$session_id": session, **(properties or {})}),
        ])

    def call(self, actor, variant, minutes, *, version=17, flag="checkout", **scope):
        props = {"$feature_flag": flag, "$feature_flag_response": variant}
        if version is not None:
            props["$feature_flag_version"] = version
        self.add(actor, "$feature_flag_called", minutes, properties=props, **scope)

    def run_model(self, **overrides):
        with duckdb.connect(str(self.warehouse)) as writer:
            if self.events:
                writer.executemany(
                    """insert into events (uuid,team_id,api_key,distinct_id,event,created_at,properties)
                    values (?,?,?,?,?,?,?)""",
                    self.events,
                )
        self.events.clear()
        engine = SidemanticAnalytics(AnalyticsConfig.from_env())
        definition = {
            "flag": "checkout", "control": "control", "allocation": self.arms, "window_hours": 2,
            "conversion_event": "bought", "guardrail_event": "$exception",
        }
        try:
            return engine.run({
                "operation": "experiments",
                "api_key": "a",
                "team_id": 1,
                "definition": definition,
                "exposure_version": 17,
                "started_at": self.start.isoformat(),
                "stopped_at": (self.start + timedelta(hours=3)).isoformat(),
                **overrides,
            })
        finally:
            engine.layer.adapter.raw_connection.close()

    def test_linked_identity_boundaries_stale_and_mixed(self):
        self.call("anon", "control", 10, session="seen")
        self.add("member", "bought", 10, session="same-time")
        self.add("member", "bought", 130, session="another-session")
        self.add("anon", "bought", 129, session="duplicate-person")
        self.call("member", "new", 25)
        self.call("member", "control", 30)
        self.call("guest", "new", 20)
        self.add("guest", "bought", 19)
        self.add("guest", "bought", 141)
        self.add("guest", "$exception", 23, project="b")
        self.add("guest", "$exception", 23, team=2)
        self.call("old", "control", 25, version=16)
        self.add("local-override", "$feature_flag_called", 26, properties={
            "$feature_flag": "checkout", "$feature_flag_response": "control",
            "$feature_flag_version": 17, "$feature_flag_original_response": "new",
        })
        self.call("unknown", "x", 25)
        self.call(None, "control", 25)
        self.call("legacy", "new", 30, version=None)
        self.add("legacy", "bought", 30)
        self.call("different-flag", "new", 30, flag="other")
        self.call("pre-experiment", "control", -1)
        self.call("after-stop", "new", 180)
        data = self.run_model()
        control, treatment = data["arms"]
        self.assertEqual((control["exposed"], control["converted"], control["mixed"]), (1, 1, 1))
        self.assertEqual((treatment["exposed"], treatment["converted"], treatment["guardrail"]), (2, 0, 0))
        self.assertEqual(treatment["unversioned"], 1)
        self.assertEqual(treatment["conversion_comparison"], {
            "absolute_lift": -1, "relative_lift": -1, "interval": None,
        })
        self.assertEqual(data["excluded_stale_calls"], 2)
        self.assertEqual(data["unknown_variant_calls"], 1)
        self.assertEqual(data["unattributed_calls"], 1)
        self.assertEqual(data["interpretation"], [
            "insufficient_outcomes", "sample_ratio_insufficient", "mixed_exposure",
            "unversioned_exposure", "invalid_exposure",
        ])

    def test_mature_balanced_arm_intervals_and_zero_guardrail_baseline(self):
        for variant, conversions in [("control", 12), ("new", 24)]:
            for person in range(40):
                actor = f"{variant}-{person}"
                self.call(actor, variant, 30)
                if person < conversions:
                    self.add(actor, "bought", 40, session="after")
        self.add("new-0", "$exception", 40)
        data = self.run_model()
        self.assertEqual(data["sample_ratio"], {"status": "pass", "p_value": 1})
        self.assertEqual(data["interpretation"], [])
        comparison = data["arms"][1]["conversion_comparison"]
        self.assertAlmostEqual(comparison["absolute_lift"], 0.3)
        self.assertAlmostEqual(comparison["relative_lift"], 1.0)
        self.assertTrue(0.04 < comparison["interval"][0] < 0.06)
        self.assertTrue(0.49 < comparison["interval"][1] < 0.53)
        guardrail = data["arms"][1]["guardrail_comparison"]
        self.assertIsNone(guardrail["relative_lift"])
        self.assertGreater(guardrail["interval"][1], 0.025)
        self.assertLess(guardrail["interval"][0], 0)

    def test_outcome_join_keeps_mature_nonconverters_and_counts_each_person_once(self):
        self.call("anon", "control", 10)
        self.call("guest", "new", 10)
        self.call("silent", "new", 10)
        self.add("member", "$exception", 11)
        self.add("member", "$exception", 12)
        self.add("guest", "bought", 11)
        self.add("guest", "bought", 12)
        self.add("never-enrolled", "bought", 12)
        arms = self.run_model()["arms"]
        self.assertEqual([(a["mature"], a["converted"], a["guardrail"]) for a in arms],
                         [(1, 0, 1), (2, 1, 0)])

    def test_detects_multi_arm_sample_ratio_mismatch_without_intervals(self):
        self.arms[0]["basis_points"] = 3500
        self.arms[1]["basis_points"] = 3500
        self.arms.append({"variant": "third", "basis_points": 3000})
        for variant, population in [("control", 100), ("new", 30), ("third", 30)]:
            for person in range(population):
                self.call(f"{variant}-{person}", variant, 30)
        data = self.run_model()
        self.assertEqual(data["interpretation"], ["sample_ratio_mismatch"])
        self.assertEqual(data["sample_ratio"]["status"], "mismatch")
        self.assertLess(data["sample_ratio"]["p_value"], 1e-10)
        self.assertIsNone(data["arms"][1]["conversion_comparison"]["interval"])

    def test_running_drop_unmatured_outcomes_without_dropping_exposure(self):
        self.start = datetime.now(timezone.utc) - timedelta(hours=1)
        self.call("fresh", "new", 15)
        self.add("fresh", "bought", 40)
        data = self.run_model(stopped_at=None)
        treatment = data["arms"][1]
        self.assertEqual((treatment["exposed"], treatment["mature"], treatment["converted"]), (1, 0, 0))
        self.assertIsNone(treatment["conversion_rate"])
        self.assertIn("followup_incomplete", data["interpretation"])


if __name__ == "__main__":
    unittest.main()
