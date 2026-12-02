import json
from contextlib import contextmanager
from decimal import Decimal
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
import sys
import tempfile
from threading import Thread
from types import SimpleNamespace
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
from benchmark_mixed import account
from verify_deployment import Client, RequestFailure


@contextmanager
def endpoint(redirect=None):
    requests = []

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *_args):
            pass

        def do_GET(self):
            requests.append(self.headers)
            self.send_response(302 if redirect and self.path == "/redirect" else 200)
            if redirect:
                self.send_header("Location", redirect)
            self.end_headers()
            self.wfile.write(b"{}")

    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        thread = Thread(target=server.serve_forever)
        thread.start()
        try:
            yield f"http://127.0.0.1:{server.server_port}", requests
        finally:
            server.shutdown()
            thread.join()


class Qualification(unittest.TestCase):
    def test_service_token_only_goes_to_the_explicit_admin_origin(self):
        with endpoint() as (capture, public), endpoint(capture) as (admin, private):
            client = Client(
                capture,
                "fixture",
                None,
                admin_origin=admin,
                access_headers={
                    "CF-Access-Client-Id": "test-id",
                    "CF-Access-Client-Secret": "test-secret",
                },
            )
            client.request("/healthz")
            client.request("/private", reviewer=True)
            with self.assertRaises(RequestFailure):
                client.request("/redirect", reviewer=True)
            self.assertEqual(len(public), 1)
            self.assertNotIn("CF-Access-Client-Secret", public[0])
            self.assertEqual(len(private), 2)
            self.assertEqual(private[0]["CF-Access-Client-Secret"], "test-secret")

    def test_measured_cost_includes_seed_event_and_all_meter_deltas(self):
        with tempfile.TemporaryDirectory() as tmp:
            report = Path(tmp) / "report.json"
            billing = Path(tmp) / "billing.json"
            report.write_text(
                json.dumps({"run_id": "sample", "capture_events_including_setup": 50})
            )
            usage = {
                "run_id": "sample",
                "line_items": [
                    {
                        "meter": "requests",
                        "before": 100,
                        "after": 120,
                        "usd_per_unit": "0.01",
                    },
                    {
                        "meter": "compute",
                        "before": 50,
                        "after": 55,
                        "usd_per_unit": "0.02",
                    },
                ],
            }
            billing.write_text(json.dumps(usage))
            args = SimpleNamespace(report=report, billing=billing, queue_log=None)
            result = account(args)
            self.assertEqual(result["incremental_usd"], Decimal("0.30"))
            self.assertEqual(
                result["incremental_usd_per_million_capture_events"], Decimal("6000")
            )
            usage["run_id"] = "different"
            billing.write_text(json.dumps(usage))
            with self.assertRaises(ValueError):
                account(args)


if __name__ == "__main__":
    unittest.main()
