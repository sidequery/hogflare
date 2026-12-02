"""Exercise saved funnel cohorts in the reviewer with a real warehouse and a restart."""

from datetime import datetime, timezone
import json
import os
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory

import duckdb

from qualify_experiments import address, launch
from validate_analytics import ROOT, create_warehouse
from verify_deployment import replay_chunk
from verify_deployment_local import pipeline


def main():
    with TemporaryDirectory(prefix="hogflare-cohort-") as temporary:
        directory = Path(temporary)
        warehouse = directory / "warehouse.duckdb"
        create_warehouse(warehouse)
        began = datetime(2025, 5, 1, 23, 56, 59, tzinfo=timezone.utc)
        millis = int(began.timestamp() * 1000)
        chunk = replay_chunk("a", "member", "overnight", millis, 1)
        chunk["properties"]["$snapshot_items"][-1]["timestamp"] = millis + 2000
        with duckdb.connect(str(warehouse)) as db:
            db.execute("update events set event = ?, properties = ?, created_at = ? where uuid = 'system'",
                       [chunk["event"], json.dumps(chunk["properties"]), began])
        query_addr, app_addr = address(), address()
        query_url, app_url = "http://" + query_addr, "http://" + app_addr
        env = {
            **os.environ, "APP_ADDR": app_addr, "POSTHOG_API_KEY": "a", "POSTHOG_TEAM_ID": "1",
            "CLOUDFLARE_PIPELINE_ENDPOINT": query_url, "HOGFLARE_QUERY_URL": query_url,
            "HOGFLARE_QUERY_ADDR": query_addr, "HOGFLARE_HOST": app_url,
            "HOGFLARE_QUERY_TOKEN": "fixture-internal", "HOGFLARE_REVIEWER_PASSWORD": "fixture-password",
            "HOGFLARE_ANALYTICS_PYTHON": sys.executable, "HOGFLARE_ANALYTICS_LOCAL_DATABASE": str(warehouse),
            "HOGFLARE_ANALYTICS_PREAGG_DATABASE": str(directory / "cache.duckdb"), "HOGFLARE_ANALYTICS_PREAGG": "0",
            "HOGFLARE_INSIGHTS_DIR": str(directory / "insights"),
        }
        profile = Path(env.get("CARGO_TARGET_DIR", ROOT / "target")) / "debug"
        with pipeline(directory, warehouse, "fixture-replay") as sink, launch([str(profile / "query_service")], env, query_url):
            env.update(HOGFLARE_REPLAY_R2_SQL_ENDPOINT=sink + "/sql", HOGFLARE_REPLAY_ACCOUNT_ID="fixture",
                       HOGFLARE_REPLAY_BUCKET="fixture", HOGFLARE_REPLAY_R2_SQL_TOKEN="fixture-replay",
                       HOGFLARE_REPLAY_EVENTS_TABLE="events")
            for phase in ("create", "reopen"):
                with launch([str(profile / "hogflare")], env, app_url):
                    subprocess.run(["bun", "tests/js_client/qualify_cohorts.js", phase], cwd=ROOT, env=env, check=True)


if __name__ == "__main__":
    main()
