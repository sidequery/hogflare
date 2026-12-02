"""Run the packaged CLI through PostHog's paginated API shape and Hogflare's real file store."""

import base64
import json
import os
import socket
import subprocess
import sys
import tempfile
import threading
import time
from contextlib import ExitStack
from datetime import datetime, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.error import URLError
from urllib.parse import parse_qs, urlsplit
from urllib.request import Request, urlopen

from validate_analytics import ROOT, create_warehouse


DATES = {"date_from": "2025-05-01", "date_to": "2025-05-04"}
SOURCE_FUNNEL = {"id": 12, "name": "Checkout funnel", "query": {
    "kind": "FunnelsQuery", "dateRange": DATES, "series": [
        {"kind": "EventsNode", "event": "opened"}, {"kind": "EventsNode", "event": "paid"}],
    "funnelsFilter": {"funnelWindowInterval": 1, "funnelWindowIntervalUnit": "hour"}}}
ENTITIES = [{"id": name, "type": "events"} for name in ("opened", "paid")]
SOURCE_RETENTION = {"id": 13, "name": "First purchase", "query": {
    "kind": "RetentionQuery", "dateRange": DATES, "retentionFilter": {
        "period": "Day", "totalIntervals": 3, "retentionType": "retention_first_time",
        "targetEntity": ENTITIES[0], "returningEntity": ENTITIES[1]}}}
HISTORICAL = [
    {"id": 14, "name": "Legacy funnel", "filters": {"insight": "FUNNELS", **DATES,
     "funnel_window_interval": 1, "funnel_window_interval_unit": "hour",
     "events": [{**ENTITIES[1], "order": 1}, {**ENTITIES[0], "order": 0}]}},
    {"id": 15, "name": "Legacy retention", "filters": {"insight": "RETENTION", **DATES,
     "retention_type": "retention_first_time", "period": "Day", "total_intervals": 3,
     "target_entity": ENTITIES[0], "returning_entity": ENTITIES[1]}},
    {"id": 16, "name": "Legacy trend", "filters": {"insight": "TRENDS", **DATES, "events": [ENTITIES[0]]}},
]


def trend(key):
    return {"id": key, "name": f"Trend {key}", "query": {
        "kind": "InsightVizNode", "source": {
            "kind": "TrendsQuery", "interval": "day", "samplingFactor": None,
            "dateRange": {"date_from": "-14d"},
            "series": [{"kind": "EventsNode", "event": "checkout", "math": "dau",
                        "properties": [{"type": "event", "key": "plan", "value": ["paid"]}]}]}}}


class PostHog(BaseHTTPRequestHandler):
    changed = False
    foreign_next = False

    def do_GET(self):
        assert self.headers["Authorization"] == "Bearer source-only"
        assert self.headers.get("CF-Access-Client-Secret") is None
        request = urlsplit(self.path)
        path = request.path.removeprefix("/api/projects/17/")
        if not path:
            value = {"id": 17, "timezone": "UTC"}
        elif path == "insights/":
            offset = parse_qs(request.query).get("offset")
            if offset:
                value = {"next": None, "results": [
                    {"id": 4, "name": "SQL", "query": {"kind": "HogQLQuery"}},
                    {**trend(5), "query": {"kind": "TrendsQuery", "series": [], "modifiers": {"a": 1}}},
                    SOURCE_FUNNEL, SOURCE_RETENTION, *HISTORICAL,
                    {"id": 17, "name": "Recurring", "query": {**SOURCE_RETENTION["query"],
                     "retentionFilter": {**SOURCE_RETENTION["query"]["retentionFilter"],
                                         "retentionType": "retention_recurring"}}},
                ]}
            else:
                assert parse_qs(request.query)["saved"] == ["true"]
                one = trend(1)
                if self.changed:
                    one["name"] = "Source changed"
                url = "http://example.invalid" if self.foreign_next else self.server.origin
                value = {"next": url + "/api/projects/17/insights/?offset=1", "results": [one]}
        elif path == "insights/2/":
            two = trend(2)
            two["query"]["source"]["dateRange"] = {"date_from": "2024-02-27", "date_to": "2024-02-29"}
            value = two
        elif path == "dashboards/":
            value = {"results": [{"id": 9}, {"id": 10}, {"id": 11}], "next": None}
        elif path in {"dashboards/9/", "dashboards/10/", "dashboards/11/"}:
            key = int(path.split("/")[1])
            tiles = [{"insight": {"id": 2}}, {"insight": {"id": 1}}] if key == 9 else [
                {"insight": {"id": 4}}, {"insight": None, "text": "Release note"}]
            if key == 11:
                tiles = [{"insight": {"id": key}} for key in [13, 16, 14]]
            value = {"id": key, "name": f"Board {key}", "tiles": tiles}
        else:
            self.send_error(404)
            return
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(json.dumps(value).encode())

    def log_message(self, *args):
        pass


def main():
    profile = Path(os.getenv("CARGO_TARGET_DIR", ROOT / "target")).resolve() / "debug"
    importer, app = profile / "import_posthog", profile / "hogflare"
    with ExitStack() as stack:
        state = Path(stack.enter_context(tempfile.TemporaryDirectory()))
        source = ThreadingHTTPServer(("127.0.0.1", 0), PostHog)
        source.origin = f"http://127.0.0.1:{source.server_port}"
        stack.callback(source.server_close)
        threading.Thread(target=source.serve_forever, daemon=True).start()
        stack.callback(source.shutdown)
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            addr = f"127.0.0.1:{sock.getsockname()[1]}"
        dest = "http://" + addr
        warehouse = state / "warehouse.duckdb"
        create_warehouse(warehouse)
        env = {"PATH": os.environ["PATH"], "APP_ADDR": addr, "POSTHOG_API_KEY": "a", "POSTHOG_TEAM_ID": "1",
               "CLOUDFLARE_PIPELINE_ENDPOINT": source.origin, "HOGFLARE_REVIEWER_PASSWORD": "local-only",
               "HOGFLARE_INSIGHTS_DIR": str(state / "insights"), "HOGFLARE_API_KEY": "a",
               "HOGFLARE_APP_DIR": str(ROOT), "HOGFLARE_ANALYTICS_PYTHON": sys.executable,
               "HOGFLARE_ANALYTICS_PREAGG": "0", "HOGFLARE_ANALYTICS_LOCAL_DATABASE": str(warehouse),
               "HOGFLARE_ANALYTICS_PREAGG_DATABASE": str(state / "cache.duckdb"),
               "PYTHONDONTWRITEBYTECODE": "1", "PYTHONPATH": os.getenv("PYTHONPATH", ""),
               "POSTHOG_HOST": source.origin, "IMPORT_LIVE_URL": dest,
               "POSTHOG_PROJECT_ID": "17", "POSTHOG_PERSONAL_API_KEY": "source-only"}
        process = subprocess.Popen([app], env=env, cwd=state, stdout=subprocess.DEVNULL)
        stack.callback(process.wait)
        stack.callback(process.terminate)
        for _ in range(100):
            try:
                with urlopen(dest + "/healthz", timeout=1):
                    break
            except URLError:
                assert process.poll() is None, "Native Hogflare failed to start"
                time.sleep(0.05)
        else:
            raise AssertionError("Native Hogflare did not become ready")

        def run(*args, expected=2):
            proc = subprocess.run([importer, "--saved-analytics", *args], env=env, cwd=state,
                                  capture_output=True, text=True, timeout=20)
            assert proc.returncode == expected, (proc.returncode, proc.stderr, proc.stdout)
            if expected == 1:
                return proc.stderr
            return {(r["resource"], r["source_id"]): r for r in json.loads(proc.stdout)["objects"]}

        auth = "Basic " + base64.b64encode(b"reviewer:local-only").decode()

        def saved(resource, key=None, update=None):
            url = f"{dest}/analytics/api/{resource}" + (f"/{key}" if key else "")
            data = json.dumps(update).encode() if update else None
            request = Request(url, data=data, method="PUT" if update else "GET",
                              headers={"Authorization": auth, "Content-Type": "application/json"})
            with urlopen(request) as response:
                return json.load(response)

        def post(path, body):
            request = Request(dest + path, data=json.dumps(body).encode(),
                              headers={"Authorization": auth, "Content-Type": "application/json"})
            with urlopen(request) as response:
                return json.load(response)

        planned = run("--dry-run")
        assert len(planned) == 13 and planned["dashboards", 9]["status"] == "planned"
        assert "--translate-behavioral" in planned["insights", 12]["reason"]
        assert "--translate-behavioral" in planned["insights", 13]["reason"]
        assert run("--dry-run", "--translate-behavioral")["dashboards", 11]["status"] == "planned"
        assert saved("insights")["insights"] == []
        absent = run("--verify")
        assert absent["insights", 1]["status"] == "conflict" and saved("insights")["insights"] == []
        imported = run()
        assert imported["insights", 4]["reason"].endswith("HogQLQuery")
        assert "modifiers" in imported["insights", 5]["reason"]
        assert "tile 2" in imported["dashboards", 10]["reason"]
        board_id = imported["dashboards", 9]["destination_id"]
        one, two = (imported["insights", key]["destination_id"] for key in [1, 2])
        board = saved("dashboards", board_id)
        assert board["tiles"] == [two, one] and board["revision"] == 1
        assert saved("insights", one)["query"] == {
            "date_preset": "utc_days_14", "metric": "events.unique_users", "event_name": "checkout",
            "granularity": "day", "property_key": "plan", "property_value": "paid"}
        assert saved("insights", two)["query"]["date_to"] == "2024-03-01T00:00:00Z"
        assert run()["dashboards", 9]["status"] == "unchanged"
        assert run("--verify")["insights", 1]["status"] == "verified"
        assert len(saved("insights")["insights"]) == 3 and len(saved("dashboards")["dashboards"]) == 1
        translated = run("--translate-behavioral")
        assert translated["insights", 17]["status"] == "unsupported"
        checked = run("--translate-behavioral", "--verify")
        for key, legacy, kind in [(12, 14, "funnel"), (13, 15, "retention")]:
            row = translated["insights", key]
            assert row["translation_notice"] and checked["insights", key]["status"] == "verified"
            assert checked["insights", legacy]["status"] == "verified"
            insight = saved("insights", row["destination_id"])
            assert insight["query"] == saved("insights", translated["insights", legacy]["destination_id"])["query"]
            query = insight["query"]
            assert query["kind"] == kind
            payload = {"kind": kind, "definition": json.loads(query["definition"]),
                       "date_from": query["date_from"], "date_to": query["date_to"]}
            request = Request(dest + "/analytics/api/behavioral-insights", data=json.dumps(payload).encode(),
                              headers={"Authorization": auth, "Content-Type": "application/json"})
            with urlopen(request) as response:
                result = json.load(response)
            if kind == "funnel":
                assert result["entered"] == result["converted"] == 1, result
            else:
                assert result["definition"]["horizon"] == 2
                cells = result["groups"][0]["cohorts"][0]["cells"]
                assert [(cell["eligible"], cell["retained"]) for cell in cells] == [(1, 0), (1, 1), (1, 0)]
        expected_tiles = [translated["insights", key]["destination_id"] for key in (13, 16, 14)]
        assert saved("dashboards", translated["dashboards", 11]["destination_id"])["tiles"] == expected_tiles
        assert run("--translate-behavioral")["insights", 12]["status"] == "unchanged"
        access = post(f"/analytics/api/insights/{one}/access", {})
        request = Request(dest + f"/api/insights/{one}/results", headers={"Authorization": "Bearer " + access["token"]})
        with urlopen(request) as response:
            period = json.load(response)["period"]
        start, end = [datetime.fromisoformat(period[key].replace("Z", "+00:00")) for key in ("date_from", "date_to")]
        assert end - start == timedelta(days=15) and start.hour == end.hour == 0
        reviewer_save = post("/analytics/api/insights", {"name": "New local save", "query": {}})
        first = saved("insights?limit=1")
        assert first["insights"][0]["id"] == reviewer_save["id"]
        second = saved("insights?limit=1&cursor=" + first["next_cursor"])
        assert second["insights"][0]["id"] in {row.get("destination_id") for row in translated.values()}
        saved("dashboards", board_id, {"name": "Reviewer changed", "tiles": [one], "revision": 1})
        assert run()["dashboards", 9]["status"] == "conflict"
        PostHog.changed = True
        assert run()["insights", 1]["status"] == "conflict"
        assert saved("insights", one)["name"] == "Trend 1"
        assert saved("dashboards", board_id)["name"] == "Reviewer changed"
        PostHog.foreign_next = True
        assert "Unexpected or repeated" in run("--dry-run", expected=1)


if __name__ == "__main__":
    main()
