"""Release markers and measured cohorts through the production DuckDB bridge."""

import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import duckdb

from validate_analytics import AnalyticsConfig, SidemanticAnalytics, ROOT, create_warehouse


class ReleaseImpact(unittest.TestCase):
    def test_persisted_marker_and_scoped_measured_impact(self):
        with tempfile.TemporaryDirectory() as folder:
            directory = Path(folder)
            warehouse = directory / "warehouse.duckdb"
            create_warehouse(warehouse)
            con = duckdb.connect(str(warehouse))
            con.execute("set timezone='UTC'")

            def capture(id, event, time, session, *, project="a", team=1, actor="member", **props):
                con.execute(
                    """insert into events (uuid,team_id,api_key,distinct_id,event,created_at,properties)
                    values (?,?,?,?,?,?,?)""",
                    [
                        id,
                        team,
                        project,
                        actor,
                        event,
                        time,
                        json.dumps({"$session_id": session, **props}),
                    ],
                )

            def call(id, time, session, variant, actor="member"):
                capture(
                    id,
                    "$feature_flag_called",
                    time,
                    session,
                    actor=actor,
                    **{"$feature_flag": "checkout", "$feature_flag_response": variant},
                )

            def issue(id, time, fingerprint):
                capture(
                    id,
                    "$exception",
                    time,
                    "s3",
                    **{"$exception_fingerprint": fingerprint, "$exception_type": "Error"},
                )

            issue("historic", "2024-01-01", "old")
            issue("recurs", "2025-01-04 13:00", "old")
            issue("new", "2025-01-04 14:00", "new")
            call("exposed", "2025-01-04 11:00", "s2", True)
            call("reevaluated", "2025-01-04 14:00", "s2", False)
            call("control", "2025-01-04 15:00", "s3", False, "control")
            call("second-session", "2025-01-04 15:01", "s4", True, "anon")
            call("server-evaluation", "2025-01-04 15:02", None, False, "server-user")
            capture("too-early", "signup", "2025-01-04 10:00", "s3")
            capture("boundary", "signup", "2025-01-05 00:00", "excluded")
            capture("wrong-team", "signup", "2025-01-04 16:00", "excluded", team=2)
            capture("wrong-project", "signup", "2025-01-04 16:00", "excluded", project="b")
            con.close()
            with patch.dict(
                os.environ,
                {
                    "POSTHOG_API_KEY": "a",
                    "HOGFLARE_ANALYTICS_LOCAL_DATABASE": str(warehouse),
                    "HOGFLARE_ANALYTICS_PREAGG_DATABASE": str(directory / "rollup.duckdb"),
                    "HOGFLARE_ANALYTICS_EVENTS_TABLE": "events",
                    "HOGFLARE_ANALYTICS_PERSONS_TABLE": "persons",
                    "HOGFLARE_ANALYTICS_MODEL_DIR": str(ROOT / "models"),
                    "HOGFLARE_ANALYTICS_PREAGG": "0",
                    "HOGFLARE_RELEASES_DATABASE": str(directory / "releases.db"),
                },
            ):
                engine = SidemanticAnalytics(AnalyticsConfig.from_env())

                def run(view, **options):
                    return engine.run(
                        dict(operation="releases", api_key="a", team_id=1, view=view, **options)
                    )

                create = dict(id="deploy1", label="Checkout", at="2025-01-04T00:00:00Z")
                marker = run("create", **create)
                self.assertEqual(run("create", **create), marker)
                self.assertTrue(run("create", **{**create, "label": "Other"})["conflict"])
                self.assertEqual(
                    run("list", start=create["at"], end="2025-01-05T00:00:00Z")["markers"], [marker]
                )
                impact = run(
                    "impact", id="deploy1", hours=24, conversion_event="signup", flag="checkout"
                )
                self.assertEqual(
                    impact["periods"],
                    {
                        "before": {"converted": 0, "eligible": 0},
                        "after": {"converted": 2, "eligible": 3},
                    },
                )
                self.assertEqual(
                    impact["exposures"],
                    [
                        {
                            "period": "after",
                            "variant": "false",
                            "exposed_people": 2,
                            "converted": 0,
                            "eligible": 1,
                        },
                        {
                            "period": "after",
                            "variant": "true",
                            "exposed_people": 1,
                            "converted": 1,
                            "eligible": 2,
                        },
                    ],
                )
                self.assertEqual([r["fingerprint"] for r in impact["issues"]], ["new"])
                self.assertEqual({r["id"] for r in impact["sessions"]}, {"s2", "s3", "s4"})
                self.assertFalse(impact["partial"])
                self.assertIsNone(run("impact", id="unknown", hours=24))
                engine.layer.adapter.raw_connection.close()


if __name__ == "__main__":
    unittest.main()
