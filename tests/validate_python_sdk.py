# /// script
# requires-python = ">=3.10"
# dependencies = ["posthog==8.6.0"]
# ///
"""Exercise the upstream Python SDK against a built Hogflare and an isolated pipeline."""

import argparse
import json
import os
import socket
import subprocess
import tempfile
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import Thread
from urllib.error import URLError
from urllib.request import urlopen

from posthog import Posthog


def verify(binary):
    received = []

    class Sink(BaseHTTPRequestHandler):
        def do_POST(self):
            received.extend(json.loads(self.rfile.read(int(self.headers["Content-Length"]))))
            self.send_response(200)
            self.end_headers()

        def log_message(self, *_args):
            pass

    project = "phc_python_v8"
    with ThreadingHTTPServer(("127.0.0.1", 0), Sink) as sink, tempfile.TemporaryDirectory() as directory:
        thread = Thread(target=sink.serve_forever, daemon=True)
        thread.start()
        try:
            with socket.socket() as port:
                port.bind(("127.0.0.1", 0))
                address = f"127.0.0.1:{port.getsockname()[1]}"
            # No inherited deployment settings or credentials reach this isolated receiver.
            env = {
                "PATH": os.environ["PATH"],
                "APP_ADDR": address,
                "POSTHOG_API_KEY": project,
                "CLOUDFLARE_PIPELINE_ENDPOINT": f"http://127.0.0.1:{sink.server_port}/",
            }
            app = subprocess.Popen([binary], env=env, cwd=directory)
            try:
                for _ in range(100):
                    if app.poll() is not None:
                        raise RuntimeError("Hogflare exited before accepting SDK requests")
                    try:
                        with urlopen(f"http://{address}/healthz", timeout=0.3):
                            break
                    except URLError:
                        time.sleep(0.05)
                else:
                    raise RuntimeError("Hogflare did not start")

                sdk = Posthog(project, host=f"http://{address}", max_retries=0)
                try:
                    checkout = sdk.capture("checkout", distinct_id="python-user", properties={"total": 42})
                    ai = sdk.capture_ai("$ai_generation", distinct_id="python-user", properties={"$ai_model": "test-model"})
                finally:
                    sdk.shutdown()
                rows = {row["uuid"]: row for row in received}
                assert rows[str(checkout)]["properties"]["total"] == 42
                assert rows[str(ai)]["properties"]["$ai_model"] == "test-model"
                assert all(row["api_key"] == project for row in received)
                print("Python 8.6.0 delivered analytics and AI events with their SDK UUIDs.")
            finally:
                app.terminate()
                app.wait(timeout=10)
        finally:
            sink.shutdown()
            thread.join(timeout=5)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--binary", type=Path, default=Path("target/debug/hogflare"))
    verify(parser.parse_args().binary.resolve())
