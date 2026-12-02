"""Browser qualification through the real app, query service, and DuckDB.

The second phase uses a disposable historical dataset so the test can exercise a
complete outcome window and shipping without changing the application clock.
"""

from contextlib import ExitStack, contextmanager
import hashlib
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import time
from urllib.error import URLError
from urllib.request import urlopen

import duckdb

from validate_analytics import ROOT, create_warehouse


FLAGS = {
    "flags": [{
        "key": "checkout",
        "version": 17,
        "filters": {
            "groups": [{"properties": [{
                "type": "person", "key": "country", "value": "US",
            }], "rollout_percentage": 100}],
            "multivariate": {"variants": [
                {"key": "control", "rollout_percentage": 40, "payload": {"copy": "old"}},
                {"key": "treatment", "rollout_percentage": 60, "payload": {"copy": "new"}},
            ]},
        },
    }, {"key": "independent", "active": True, "rollout_percentage": 95}],
}


def address():
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        return "{}:{}".format(*listener.getsockname())


@contextmanager
def launch(command, env, url):
    with subprocess.Popen(command, env=env, cwd=ROOT, start_new_session=True) as child:
        try:
            for _ in range(100):
                if child.poll() is not None:
                    raise RuntimeError(f"{command[0]} exited {child.returncode}")
                try:
                    with urlopen(url + "/healthz", timeout=1):
                        break
                except URLError:
                    time.sleep(0.05)
            else:
                raise RuntimeError(f"{url} did not become ready")
            yield
        finally:
            # The query service starts a child analytics interpreter in its session.
            try:
                os.killpg(child.pid, 15)
            except ProcessLookupError:
                pass


def browser(env, origin, experiment_id=None):
    updated = {**env, "HOGFLARE_HOST": origin}
    if experiment_id:
        updated["HOGFLARE_EXPERIMENT_ID"] = experiment_id
    subprocess.run(
        ["bun", "tests/js_client/experiments_ui.js"], cwd=ROOT, env=updated, check=True,
    )


def mature_fixture(warehouse, flags_dir):
    project = flags_dir / hashlib.sha256(b"a").hexdigest()
    head = max(project.glob("*.json"), key=lambda path: int(path.stem))
    stored = json.loads(head.read_text())
    experiment, = stored["experiments"]
    assert experiment["stopped_at"] and experiment["shipped_at"] is None
    experiment["started_at"] = "2025-06-10T10:00:00Z"
    experiment["stopped_at"] = "2025-06-10T11:00:00Z"
    head.write_text(json.dumps(stored))
    events = []
    for variant, conversions in [("control", 10), ("treatment", 24)]:
        for person in range(40):
            actor = f"{variant}-{person}"
            events.append((actor + "-exposure", actor, "$feature_flag_called", "2025-06-10 10:30:00",
                           {"$feature_flag": "checkout", "$feature_flag_response": variant,
                            "$feature_flag_version": experiment["exposure_version"]}))
            if person < conversions:
                events.append((actor + "-conversion", actor, "bought", "2025-06-10 11:10:00", {}))
            if variant == "treatment" and person < 2:
                events.append((actor + "-error", actor, "$exception", "2025-06-10 11:10:00", {}))
    with duckdb.connect(str(warehouse)) as db:
        db.execute("set timezone='UTC'")
        db.executemany(
            """insert into events (uuid, team_id, api_key, distinct_id, event, created_at, properties)
            values (?, 1, 'a', ?, ?, ?, ?)""",
            [(uuid, actor, name, stamp, json.dumps(props)) for uuid, actor, name, stamp, props in events],
        )
    return experiment["id"]


def main():
    with tempfile.TemporaryDirectory(prefix="hogflare-exp-") as temporary:
        path = Path(temporary)
        warehouse = path / "warehouse.duckdb"
        flags_dir = path / "flags"
        create_warehouse(warehouse)
        query_address, app_address = address(), address()
        query_url, app_url = f"http://{query_address}", f"http://{app_address}"
        env = {
            **os.environ,
            "APP_ADDR": app_address,
            "POSTHOG_API_KEY": "a",
            "POSTHOG_TEAM_ID": "1",
            "CLOUDFLARE_PIPELINE_ENDPOINT": query_url,
            "HOGFLARE_QUERY_ADDR": query_address,
            "HOGFLARE_QUERY_URL": query_url,
            "HOGFLARE_QUERY_TOKEN": "fixture-internal",
            "HOGFLARE_REVIEWER_PASSWORD": "fixture-password",
            "HOGFLARE_FEATURE_FLAGS": json.dumps(FLAGS),
            "HOGFLARE_FLAGS_DIR": str(flags_dir),
            "HOGFLARE_ANALYTICS_PYTHON": sys.executable,
            "HOGFLARE_ANALYTICS_LOCAL_DATABASE": str(warehouse),
            "HOGFLARE_ANALYTICS_PREAGG_DATABASE": str(path / "cache.duckdb"),
            "HOGFLARE_ANALYTICS_MODEL_DIR": str(ROOT / "models"),
            "HOGFLARE_ANALYTICS_PREAGG": "0",
            "HOGFLARE_RELEASES_DATABASE": str(path / "release.sqlite3"),
            "PYTHONDONTWRITEBYTECODE": "1",
        }
        profile = Path(env.get("CARGO_TARGET_DIR", ROOT / "target")) / "debug"

        @contextmanager
        def services():
            with ExitStack() as stack:
                stack.enter_context(launch([str(profile / "query_service")], env, query_url))
                stack.enter_context(launch([str(profile / "hogflare")], env, app_url))
                yield

        with services():
            browser(env, app_url)
        matured_warehouse = path / "matured.duckdb"
        create_warehouse(matured_warehouse)
        experiment_id = mature_fixture(matured_warehouse, flags_dir)
        env["HOGFLARE_ANALYTICS_LOCAL_DATABASE"] = str(matured_warehouse)
        env["HOGFLARE_ANALYTICS_PREAGG_DATABASE"] = str(path / "matured-cache.duckdb")
        with services():
            browser(env, app_url, experiment_id)
        print("Experiment browser qualification passed across app and query service restarts.")


if __name__ == "__main__":
    main()
