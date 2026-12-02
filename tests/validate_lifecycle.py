# /// script
# requires-python = ">=3.11"
# dependencies = ["pyiceberg[pyarrow,sql-sqlite]==0.12.0"]
# ///
"""Exercise the operator CLI with real Iceberg tables, files, revisions and a live-store fixture."""

import json
import os
import subprocess
import sys
import tempfile
import threading
import unittest
from datetime import UTC, datetime, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from uuid import uuid4

import pyarrow as pa
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.expressions import And, EqualTo

ROOT = Path(__file__).resolve().parents[1]
CLI = ROOT / "scripts/data_lifecycle.py"
BRIDGE = ROOT / "scripts/product_analytics_sidemantic.py"
PROJECT, OTHER = "phc_a", "phc_b"


class LifecycleTest(unittest.TestCase):
    def setUp(self):
        work = tempfile.TemporaryDirectory()
        self.addCleanup(work.cleanup)
        self.directory = Path(work.name)
        self.journal = self.directory / "job.json"
        uri = f"sqlite:///{self.directory}/catalog.sqlite"
        store = f"file://{self.directory}/iceberg"
        self.env = {
            **os.environ,
            "PYICEBERG_CATALOG__LOCAL__TYPE": "sql",
            "PYICEBERG_CATALOG__LOCAL__URI": uri,
            "PYICEBERG_CATALOG__LOCAL__WAREHOUSE": store,
            "POSTHOG_API_KEY": PROJECT,
            "HOGFLARE_ANALYTICS_LOCAL_DATABASE": str(self.directory / "source"),
            "HOGFLARE_ANALYTICS_PREAGG_DATABASE": str(self.directory / "rollup.duckdb"),
            "HOGFLARE_LIFECYCLE_TOKEN": "operator-fixture",
            "HOGFLARE_REVIEWER_PASSWORD": "reviewer-fixture",
            "CF_ACCESS_CLIENT_ID": "",
            "CF_ACCESS_CLIENT_SECRET": "",
        }
        Path(self.env["HOGFLARE_ANALYTICS_LOCAL_DATABASE"]).touch()
        self.cache = Path(
            subprocess.check_output([sys.executable, BRIDGE, "--cache-path"], env=self.env, text=True).strip()
        )
        self.cache.write_bytes(b"disposable cached rollups")
        self.catalog = SqlCatalog("local", uri=uri, warehouse=store)
        self.catalog.create_namespace("default")
        s, stamp = pa.string(), pa.timestamp("us", tz="UTC")
        self.events = self.catalog.create_table(
            "default.hogflare_events",
            pa.schema(
                [
                    ("uuid", s),
                    ("distinct_id", s),
                    ("person_id", s),
                    ("api_key", s),
                    ("event", s),
                    ("created_at", stamp),
                ]
            ),
        )
        self.persons = self.catalog.create_table(
            "default.hogflare_persons",
            pa.schema(
                [
                    ("uuid", s),
                    ("person_id", s),
                    ("api_key", s),
                    ("distinct_ids", pa.list_(s)),
                    ("canonical_distinct_id", s),
                    ("updated_at", stamp),
                ]
            ),
        )
        self.person_id = "historical-import-key"
        self.others_id = str(uuid4())
        self.today = datetime.now(UTC)
        self.old = self.today - timedelta(days=60)
        self.append(
            self.events,
            [
                self.event(PROJECT, self.person_id, "alice", "$pageview", self.old),
                self.event(PROJECT, None, "guest", "$snapshot", self.old),
                self.event(OTHER, self.person_id, "alice", "$snapshot", self.old),
                self.event(PROJECT, self.others_id, "bob", "$pageview", self.today),
            ],
        )
        self.append(
            self.persons,
            [
                self.person(PROJECT, self.person_id, ["alice", "guest"], self.old),
                self.person(OTHER, self.person_id, ["alice", "guest"], self.old),
                self.person(PROJECT, self.others_id, ["bob"], self.today),
            ],
        )
        self.present = {"guest", "alice"}
        self.erased = []
        self.fail_next_erase = False
        fixture = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *_):
                pass

            def do_POST(self):
                data = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                if (
                    self.path != "/internal/lifecycle/identity"
                    or data["project"] != PROJECT
                    or data["person_id"] != fixture.person_id
                    or self.headers.get("x-hogflare-lifecycle-token") != "operator-fixture"
                    or (fixture.env["CF_ACCESS_CLIENT_ID"] and (
                        self.headers.get("CF-Access-Client-Id") != "publisher.access"
                        or self.headers.get("CF-Access-Client-Secret") != "access-fixture"
                        or self.headers.get("Authorization") is not None
                    ))
                ):
                    self.send_error(403)
                    return
                alias = data["distinct_id"]
                present = alias in fixture.present
                if data["action"] == "erase":
                    if fixture.fail_next_erase:
                        fixture.fail_next_erase = False
                        self.send_error(503)
                        return
                    fixture.erased.append(alias)
                    fixture.present.discard(alias)
                    present = False
                value = {
                    "present": present,
                    "canonical_id": "alice" if present else None,
                    "aliases": sorted(fixture.present) if present else [],
                }
                self.send_response(200)
                self.end_headers()
                self.wfile.write(json.dumps(value).encode())

        self.worker = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        threading.Thread(target=self.worker.serve_forever, daemon=True).start()
        self.addCleanup(self.worker.server_close)
        self.addCleanup(self.worker.shutdown)

    @staticmethod
    def append(table, rows):
        table.append(pa.Table.from_pylist(rows, schema=table.schema().as_arrow()))

    @staticmethod
    def event(project, person, actor, name, timestamp):
        return {
            "uuid": str(uuid4()),
            "api_key": project,
            "distinct_id": actor,
            "person_id": person,
            "event": name,
            "created_at": timestamp,
        }

    @staticmethod
    def person(project, person, aliases, timestamp):
        return {
            "uuid": str(uuid4()),
            "api_key": project,
            "distinct_ids": aliases,
            "canonical_distinct_id": aliases[0],
            "person_id": person,
            "updated_at": timestamp,
        }

    def cli(self, command, *args, expected=0):
        result = subprocess.run(
            [sys.executable, CLI, command, "--journal", self.journal, *args],
            env=self.env,
            capture_output=True,
            check=False,
            text=True,
        )
        self.assertEqual(result.returncode, expected, result.stderr)
        return json.loads(result.stdout) if result.stdout else result.stderr

    def plan(self, *args, expected=0):
        return self.cli("plan", "--project", PROJECT, "--catalog", "local", *args, expected=expected)

    def erase_plan(self, *args, expected=0):
        return self.plan(
            "erase",
            "--worker",
            f"http://127.0.0.1:{self.worker.server_port}",
            "--person-id",
            self.person_id,
            *args,
            expected=expected,
        )

    def test_resume_after_cross_store_failure(self):
        self.env.update(CF_ACCESS_CLIENT_ID="publisher.access", CF_ACCESS_CLIENT_SECRET="access-fixture")
        plan = self.erase_plan()
        self.assertEqual(plan["rows"], {"events": 2, "persons": 1})
        self.assertTrue(self.cache.exists())
        self.assertEqual(self.events.refresh().scan().count(), 4)
        self.fail_next_erase = True
        self.cli("apply", "--confirm-job", plan["job"], expected=1)
        self.assertEqual(self.events.refresh().scan().count(), 2)
        self.assertEqual(self.present, {"guest", "alice"})
        status = self.cli("apply", "--confirm-job", plan["job"], expected=2)
        self.assertEqual(status["state"], "files_pending")
        self.assertEqual(self.erased, ["guest", "alice"])
        self.assertEqual(self.persons.refresh().scan().count(), 2)
        self.assertEqual(sorted(self.events.scan().to_arrow()["api_key"].to_pylist()), [PROJECT, OTHER])
        self.assertEqual(status["remaining_catalog_data_files"], {"persons": 1, "events": 1})
        self.assertFalse(self.cache.exists())
        self.assertTrue(Path(self.env["HOGFLARE_ANALYTICS_LOCAL_DATABASE"]).exists())
        self.assertEqual(self.cli("verify", expected=2)["state"], "files_pending")
        receipt = self.cli("receipt")
        self.assertNotIn("alice", json.dumps(receipt))
        self.assertNotIn(self.person_id, json.dumps(receipt))
        self.assertEqual(receipt["history"][-1]["verification"]["remaining_rows"]["events"], 0)
        self.assertEqual(self.journal.stat().st_mode & 0o777, 0o600)

    def test_reject_unproved_alias_before_writes(self):
        error = self.erase_plan("--distinct-id", "unrelated-guest", expected=1)
        self.assertIn("no identity link", error)
        self.assertFalse(self.journal.exists())
        self.assertEqual(self.events.refresh().scan().count(), 4)

    def test_project_retention_and_unattributed_rows(self):
        self.append(self.events, [self.event(None, None, "legacy", "$pageview", self.old)])
        plan = self.plan("retention", "--days", "30")
        self.assertEqual(plan["rows"], {"events": 2, "persons": 1})
        error = self.cli("apply", "--confirm-job", str(uuid4()), expected=1)
        self.assertIn("confirmation", error)
        status = self.cli("apply", "--confirm-job", plan["job"], expected=2)
        self.assertEqual(status["rows_requiring_project_attribution"]["events"], 1)
        self.assertEqual(status["remaining_rows"], {"events": 0, "persons": 0})
        self.assertEqual(self.events.refresh().scan().count(), 3)

    def test_rebuilt_cache_and_explicit_replica_verification(self):
        replica = self.directory / "legacy-cache.duckdb"
        replica.touch()
        plan = self.plan("--check-cache-file", str(replica), "retention", "--days", "365")
        status = self.cli("apply", "--confirm-job", plan["job"], expected=2)
        self.assertEqual(status["remaining_additional_caches"], 1)
        self.assertTrue(replica.exists())
        # The primary cache is allowed to rebuild from the verified source after apply.
        self.cache.write_bytes(b"freshly computed")
        replica.unlink()
        self.assertEqual(self.cli("verify")["state"], "verified")
        self.assertEqual(self.events.refresh().scan().count(), 4)

    def test_retention_refuses_misconfigured_timestamp_column(self):
        schema = self.events.schema().as_arrow()
        index = schema.get_field_index("created_at")
        self.catalog.create_table("default.legacy_text_dates", schema.set(index, pa.field("created_at", pa.string())))
        error = self.plan("--events", "default.legacy_text_dates", "retention", "--days", "90", expected=1)
        self.assertIn("Unexpected Hogflare field type for events.created_at", error)
        self.assertFalse(self.journal.exists())

    def test_expired_person_snapshot_and_overlapping_group_id(self):
        self.present.clear()
        self.persons.delete(And(EqualTo("api_key", PROJECT), EqualTo("person_id", self.person_id)))
        self.append(
            self.events,
            [
                self.event(PROJECT, None, "guest", name, self.old)
                for name in ("$groupidentify", "$error_issue_status")
            ],
        )
        plan = self.erase_plan()
        self.assertEqual(plan["rows"], {"events": 2, "persons": 0})
        self.assertEqual(
            self.cli("apply", "--confirm-job", plan["job"], expected=2)["state"], "files_pending"
        )
        survivors = self.events.refresh().scan(row_filter=EqualTo("distinct_id", "guest")).to_arrow()
        self.assertEqual(sorted(survivors["event"].to_pylist()), ["$error_issue_status", "$groupidentify"])


if __name__ == "__main__":
    unittest.main()
