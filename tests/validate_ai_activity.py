"""AI and MCP activity integration tests against the deployed warehouse query bridge."""

import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import duckdb
from validate_analytics import AnalyticsConfig, SidemanticAnalytics, ROOT, create_warehouse


def seed_activity(path):
    create_warehouse(path)
    con = duckdb.connect(str(path))
    trace = {"$ai_trace_id": "support-trace"}
    tool = {"$mcp_source": "posthog_mcp_analytics", "$mcp_tool_name": "search_docs",
            "$mcp_client_name": "Acme", "$session_id": "recorded"}
    events = [
        ("trace", "$ai_trace", {**trace, "$ai_span_name": "Support lookup", "$ai_total_cost_usd": 1000}),
        ("span", "$ai_span", {**trace, "$ai_span_id": "agent", "$ai_span_name": "Answer ticket"}),
        ("gen", "$ai_generation", {**trace, "$ai_parent_id": "agent", "$ai_model": "support-model",
                                   "$ai_input_tokens": 250, "$ai_output_tokens": 12, "$ai_total_cost_usd": 0.00123,
                                   "$ai_latency": 0.8, "$ai_is_error": False, "$session_id": "recorded"}),
        ("call1", "$mcp_tool_call", {**trace, **tool, "$mcp_client_name": "Support desk",
                                     "$mcp_duration_ms": 100, "$mcp_is_error": True}),
        ("call2", "$mcp_tool_call", {**tool, "$mcp_duration_ms": 300, "$mcp_is_error": False}),
        ("recording", "$snapshot", {"session_id": "recorded"}),
        ("exception", "$exception", {**trace, "$exception_fingerprint": "failed-call",
                                     "$exception_list": [{"type": "ToolError", "value": "Timeout"}]}),
        ("unpriced", "$ai_generation", {"$ai_model": "local-model", "$ai_session_id": "recorded"}),
        ("app-error", "$ai_generation", {"$ai_trace_id": "errors", "$ai_http_status": 200, "$ai_error": "timeout"}),
        ("http-error", "$ai_generation", {"$ai_trace_id": "errors", "$ai_http_status": 500}),
        ("explicit-success", "$ai_generation", {"$ai_trace_id": "errors", "$ai_http_status": 500, "$ai_is_error": False}),
        ("no-error", "$ai_generation", {"$ai_trace_id": "errors"}),
    ]
    for i, (uuid, event, props) in enumerate(events):
        con.execute("""
            insert into events(uuid,team_id,api_key,distinct_id,event,created_at,properties)
            values (?,1,'a','member',?,now() - interval '1 hour' + ? * interval '1 second',?)
        """, [uuid, event, i, json.dumps(props)])
    for extra in ("select * from events where uuid='gen'",
                  "select * replace ('b' as api_key) from events where uuid='gen'",
                  "select * replace (9 as team_id) from events where uuid='gen'"):
        con.execute("insert into events " + extra)
    con.close()


class ActivityTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.temp = tempfile.TemporaryDirectory()
        warehouse = Path(cls.temp.name) / "warehouse.duckdb"
        seed_activity(warehouse)
        with patch.dict(os.environ, {
            "POSTHOG_API_KEY": "a", "HOGFLARE_ANALYTICS_LOCAL_DATABASE": str(warehouse),
            "HOGFLARE_ANALYTICS_PREAGG_DATABASE": str(warehouse.with_name("cache.duckdb")),
            "HOGFLARE_ANALYTICS_EVENTS_TABLE": "events", "HOGFLARE_ANALYTICS_PERSONS_TABLE": "persons",
            "HOGFLARE_ANALYTICS_MODEL_DIR": str(ROOT / "models"), "HOGFLARE_ANALYTICS_PREAGG": "0",
        }):
            cls.runner = SidemanticAnalytics(AnalyticsConfig.from_env())

    @classmethod
    def tearDownClass(cls):
        cls.runner.layer.adapter.raw_connection.close()
        cls.temp.cleanup()

    def activity(self, **params):
        return self.runner.run({"operation": "ai_activity", "api_key": "a", "team_id": 1, **params})

    def test_usage_and_reporting_coverage(self):
        data = self.activity()
        groups = {(r["kind"], r["label"]): r for r in data["breakdown"]}
        row = groups["tool", "search_docs"]
        self.assertEqual((row["calls"], row["failures"], row["p95_ms"]), (2, 1, 290))
        self.assertEqual(groups["client", "Support desk"]["failures"], 1)
        self.assertEqual(groups["client", "Acme"]["failures"], 0)
        row = groups["model", "support-model"]
        self.assertEqual((row["calls"], row["input_tokens"], row["output_tokens"], row["p95_ms"], row["cost_usd"]),
                         (1, 250, 12, 800, 0.00123))
        self.assertIsNone(groups["model", "local-model"]["cost_usd"])
        with self.assertRaises(ValueError):
            self.activity(api_key="b")
        self.assertEqual(self.activity(team_id=2)["runs"], [])

    def test_failed_tool_call_to_client_and_trace(self):
        calls = self.activity(dimension="tool", label="search_docs", failures_only=True)["calls"]
        self.assertEqual([(r["client"], r["group_type"], r["group_id"]) for r in calls],
                         [("Support desk", "trace", "support-trace")])
        trace = self.activity(group_type=calls[0]["group_type"], group_id=calls[0]["group_id"])["timeline"]
        call = next(r for r in trace if r["uuid"] == calls[0]["uuid"])
        self.assertEqual((call["name"], call["client"], call["failed"]), ("search_docs", "Support desk", True))
        self.assertEqual(len(self.activity(dimension="tool", label="search_docs")["calls"]), 2)
        self.assertEqual(self.activity(dimension="client", label="Acme", failures_only=True)["calls"], [])

    def test_generation_failure_precedence(self):
        rows = self.activity(group_type="trace", group_id="errors")["timeline"]
        self.assertEqual({row["uuid"]: row["failed"] for row in rows},
                         {"app-error": True, "http-error": True, "explicit-success": False, "no-error": False})
        run = next(row for row in self.activity()["runs"] if row["group_id"] == "errors")
        self.assertEqual(run["failures"], 2)

    def test_timeline_and_evidence(self):
        rows = self.activity(group_type="trace", group_id="support-trace")["timeline"]
        self.assertEqual([r["uuid"] for r in rows], ["trace", "span", "gen", "call1", "exception"])
        self.assertEqual(rows[2]["parent_id"], "agent")
        self.assertTrue(rows[2]["has_replay"])
        self.assertFalse(rows[0]["has_replay"])
        self.assertEqual(rows[-1]["issue"], "failed-call")
        missing = self.activity(group_type="event", group_id="unpriced")["timeline"]
        self.assertFalse(missing[0]["has_replay"])
        self.assertEqual(self.activity(group_type="session", group_id="recorded")["timeline"][0]["uuid"], "call2")
        self.assertEqual(self.activity(group_type="trace", group_id="other")["timeline"], [])


if __name__ == "__main__":
    unittest.main()
