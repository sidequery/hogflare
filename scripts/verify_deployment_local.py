# /// script
# requires-python = ">=3.11"
# dependencies = ["duckdb==1.5.6", "pytz"]
# ///
"""Qualify freshly built binaries using a private, temporary local Pipeline and warehouse."""

import argparse
from contextlib import ExitStack, contextmanager
from datetime import datetime, timezone
import hmac
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import signal
import socket
import subprocess
import sys
import tempfile
from threading import Thread
import time
import uuid

import duckdb

from benchmark import add_workload, run_benchmark
from benchmark_mixed import run_mixed
from admin_auth import admin_headers
from verify_deployment import Client, verify
from verify_issue_investigation import verify_issue_investigation

ROOT = Path(__file__).resolve().parents[1]
TYPES = {
    "string": "varchar",
    "int64": "bigint",
    "list": "varchar[]",
    "timestamp": "timestamptz",
    "json": "json",
    "bool": "boolean",
    "boolean": "boolean",
}


def create_warehouse(directory):
    database = directory / "warehouse.duckdb"
    with duckdb.connect(str(database)) as db:
        for name in ("events", "persons"):
            fields = json.loads((ROOT / "scripts" / f"{name}-pipeline-schema.json").read_text())[
                "fields"
            ]
            path = directory / f"{name}.ndjson"
            path.touch()
            columns = {field["name"]: TYPES[field["type"]] for field in fields}
            # Parameterize paths via the relational API; views stay live as the sink appends.
            db.read_json(str(path), format="newline_delimited", columns=columns).create_view(name)
    return database


def utc_json(value):
    if isinstance(value, datetime):
        return value.astimezone(timezone.utc).isoformat()
    raise TypeError(f"Unexpected warehouse value: {type(value)}")


@contextmanager
def pipeline(directory, database, token):
    class Sink(BaseHTTPRequestHandler):
        def log_message(self, *_args):
            pass

        def do_POST(self):
            try:
                if not hmac.compare_digest(
                    self.headers.get("Authorization", ""), f"Bearer {token}"
                ):
                    self.send_error(401)
                    return
                body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                if self.path in ("/events", "/persons") and isinstance(body, list):
                    with (directory / f"{self.path[1:]}.ndjson").open("a") as file:
                        file.write("".join(json.dumps(row) + "\n" for row in body))
                    response = {"success": True}
                elif self.path == "/sql" and isinstance(body, dict):
                    # Only queries from the generated replay client in this private fixture reach DuckDB.
                    with duckdb.connect(str(database), read_only=True) as db:
                        db.execute(
                            "create temp macro json_get_str(obj, k) as json_extract_string(obj, '/' || k)"
                        )
                        db.execute(
                            "create temp macro json_get_json(obj, k) as json_extract(obj, '/' || k)"
                        )
                        cur = db.execute(body["query"])
                        keys = [column[0] for column in cur.description]
                        rows = [dict(zip(keys, row)) for row in cur.fetchall()]
                        for row in rows:
                            if isinstance(row.get("properties"), str):
                                row["properties"] = json.loads(row["properties"])
                    response = {"result": {"rows": rows}}
                else:
                    self.send_error(404)
                    return
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.end_headers()
                self.wfile.write(json.dumps(response, default=utc_json).encode())
            except Exception as err:
                print(f"Fixture {self.path}: {err}", file=sys.stderr)
                self.send_error(500, "Fixture failed")

    with ThreadingHTTPServer(("127.0.0.1", 0), Sink) as server:
        thread = Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            yield f"http://127.0.0.1:{server.server_port}"
        finally:
            server.shutdown()
            thread.join(timeout=5)


def available_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


@contextmanager
def process(binary, env, directory, stderr=None):
    with subprocess.Popen(
        [str(binary.resolve())],
        cwd=directory,
        env=env,
        start_new_session=True,
        stderr=stderr,
    ) as proc:
        try:
            yield proc
        finally:
            # The query service also owns an interpreter child.
            try:
                os.killpg(proc.pid, signal.SIGTERM)
            except ProcessLookupError:
                pass
            proc.wait(timeout=10)


def wait_listener(proc, port):
    end = time.monotonic() + 15
    while time.monotonic() < end:
        if proc.poll() is not None:
            raise RuntimeError(f"Service exited before opening its listener ({proc.returncode})")
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.2):
                return
        except ConnectionError:
            time.sleep(0.05)
    raise TimeoutError("Service did not open its listener")


def local(args):
    with tempfile.TemporaryDirectory(prefix="hogflare-qualification-") as tmp, ExitStack() as stack:
        directory = Path(tmp)
        database = create_warehouse(directory)
        sink_key = str(uuid.uuid4())
        sink = stack.enter_context(pipeline(directory, database, sink_key))
        project = "phc_local_qualification"
        password = "local-qualification" if args.keep_open else str(uuid.uuid4())
        safe_env = {
            key: value
            for key, value in os.environ.items()
            if not key.startswith(("CLOUDFLARE_", "CF_ACCESS_", "HOGFLARE_", "POSTHOG_", "PERSON_DEBUG_"))
        }
        common = {
            **safe_env,
            "POSTHOG_API_KEY": project,
            "HOGFLARE_QUERY_TOKEN": str(uuid.uuid4()),
            "HOGFLARE_APP_DIR": str(ROOT),
            "HOGFLARE_SOURCEMAPS_DIR": str(directory / "sourcemaps"),
            "HOGFLARE_ANALYTICS_MODEL_DIR": str(ROOT / "models"),
            "HOGFLARE_ANALYTICS_EVENTS_TABLE": "events",
            "HOGFLARE_ANALYTICS_PERSONS_TABLE": "persons",
            "HOGFLARE_ANALYTICS_LOCAL_DATABASE": str(database),
            "HOGFLARE_ANALYTICS_PREAGG_DATABASE": str(directory / "cache.duckdb"),
            "HOGFLARE_ANALYTICS_PREAGG": "0",
        }
        if os.environ.get("HOGFLARE_ANALYTICS_PYTHON"):
            common["HOGFLARE_ANALYTICS_PYTHON"] = os.environ["HOGFLARE_ANALYTICS_PYTHON"]
        query_port = available_port()
        queue_log = directory / "query.stderr"
        service = stack.enter_context(
            process(
                args.query_binary,
                {
                    **common,
                    "HOGFLARE_QUERY_ADDR": f"127.0.0.1:{query_port}",
                    "HOGFLARE_QUERY_QUEUE_TIMINGS": "1" if args.mixed_only else "0",
                },
                directory,
                stack.enter_context(queue_log.open("w")) if args.mixed_only else None,
            )
        )
        wait_listener(service, query_port)
        app_port = available_port()
        app_env = {
            **safe_env,
            "POSTHOG_API_KEY": project,
            "HOGFLARE_REVIEWER_PASSWORD": password,
            "APP_ADDR": f"127.0.0.1:{app_port}",
            "HOGFLARE_QUERY_URL": f"http://127.0.0.1:{query_port}",
            "HOGFLARE_QUERY_TOKEN": common["HOGFLARE_QUERY_TOKEN"],
            "POSTHOG_SESSION_RECORDING_ENDPOINT": "/s/",
            "CLOUDFLARE_PIPELINE_ENDPOINT": sink + "/events",
            "CLOUDFLARE_PIPELINE_AUTH_TOKEN": sink_key,
            "CLOUDFLARE_PERSONS_PIPELINE_ENDPOINT": sink + "/persons",
            "CLOUDFLARE_PERSONS_PIPELINE_AUTH_TOKEN": sink_key,
            "HOGFLARE_REPLAY_R2_SQL_ENDPOINT": sink + "/sql",
            "HOGFLARE_REPLAY_ACCOUNT_ID": "fixture",
            "HOGFLARE_REPLAY_BUCKET": "fixture",
            "HOGFLARE_REPLAY_R2_SQL_TOKEN": sink_key,
            "HOGFLARE_REPLAY_EVENTS_TABLE": "events",
        }
        app = stack.enter_context(process(args.binary, app_env, directory))
        wait_listener(app, app_port)
        client = Client(f"http://127.0.0.1:{app_port}", project, admin_headers(app_env))
        if args.mixed_only:
            return {"mixed": run_mixed(client, args, queue_log)}
        result = {"canary": verify(client, args.timeout, args.poll)}
        if "failed_stage" not in result["canary"]:
            result["benchmarks"] = run_benchmark(client, args)
            result["issue_investigation"] = verify_issue_investigation(client)
            if args.browser_check:
                browser_env = {
                    **safe_env,
                    "HOGFLARE_HOST": client.base,
                    "HOGFLARE_REVIEWER_PASSWORD": password,
                    "HOGFLARE_CANARY_RUN_ID": result["canary"]["run_id"],
                    "HOGFLARE_CANARY_ANCHOR_MS": "1000",
                }
                if "HOGFLARE_SCREENSHOT_DIR" in os.environ:
                    browser_env["HOGFLARE_SCREENSHOT_DIR"] = os.environ["HOGFLARE_SCREENSHOT_DIR"]
                run = subprocess.run(
                    ["bun", str(ROOT / "tests/js_client/qualify_insight_workflow.js")],
                    env=browser_env,
                    capture_output=True,
                    text=True,
                    timeout=180,
                )
                if run.returncode:
                    raise RuntimeError(f"Browser qualification failed: {run.stderr.strip()}")
                result["browser_workflow"] = json.loads(run.stdout)
                # Capture a real compressed PostHog recording on a separate origin and
                # reopen it through the same warehouse, SQL endpoint and shipped player.
                browser_env.update(
                    HOGFLARE_API_KEY=project,
                    HOGFLARE_DISTINCT_ID=f"browser-replay-{result['canary']['run_id']}",
                )
                for script in ("posthog_session_replay_playwright.js", "verify_rrweb_playback.js"):
                    subprocess.run(
                        ["bun", str(ROOT / "tests/js_client" / script)],
                        env=browser_env,
                        check=True,
                        stdout=subprocess.DEVNULL,
                        timeout=60,
                    )
                result["browser_workflow"]["sdk_recording_shared_link"] = "reopened"
        if args.keep_open and "failed_stage" not in result["canary"]:
            print(json.dumps(result, indent=2), flush=True)
            print(
                f"Fixture ready at {client.base}; interrupt to clean up.",
                file=sys.stderr,
                flush=True,
            )
            try:
                signal.pause()
            except KeyboardInterrupt:
                pass
        return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, default=ROOT / "target/debug/hogflare")
    parser.add_argument("--query-binary", type=Path, default=ROOT / "target/debug/query_service")
    parser.add_argument("--timeout", type=float, default=60)
    parser.add_argument("--poll", type=float, default=0.25)
    parser.add_argument(
        "--mixed-only",
        action="store_true",
        help="Run the concurrent workload on the temporary warehouse",
    )
    parser.add_argument("--writers", type=int, default=2)
    parser.add_argument(
        "--browser-check",
        action="store_true",
        help="Also exercise saving an insight, finding a contributor and opening its timestamped replay in Chromium",
    )
    parser.add_argument(
        "--keep-open",
        action="store_true",
        help="Keep local fixture open after success; access as reviewer / local-qualification",
    )
    add_workload(parser)
    args = parser.parse_args()
    if args.mixed_only and (args.browser_check or args.keep_open):
        parser.error("--mixed-only runs the concurrent workload independently")
    report = local(args)
    if not args.keep_open or "failed_stage" in report.get("canary", {}):
        print(json.dumps(report, indent=2))
    sys.exit(int("failed_stage" in report.get("canary", {})))
