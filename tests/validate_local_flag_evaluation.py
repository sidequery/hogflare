# /// script
# requires-python = ">=3.10"
# dependencies = ["posthog==8.6.0"]
# ///
"""Exercise real server SDK pollers and remote fallback against a built Hogflare."""

import argparse
import base64
import json
import os
import shlex
import socket
import subprocess
import sys
import tempfile
import time
import warnings
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import Thread
from urllib.error import HTTPError, URLError
from urllib.parse import urlsplit
from urllib.request import Request, urlopen

PROJECT = "phc_local_flag_evaluation"
SECRET = "phx_local_flag_evaluation"
ROTATED_SECRET = "phx_rotated_local_flag_evaluation"
REVIEWER = "Basic " + base64.b64encode(b"reviewer:review-password").decode()
DEFINITIONS_PATH = "/flags/definitions"
LEGACY_PATH = "/api/feature_flag/local_evaluation/"
COMPANY = "acme"
GROUP_MAPPING = {"3": "workspace"}
FLAGS = [
    {"id": 1, "key": "published", "payload": {"message": "enabled"}},
    {
        "id": 2, "key": "release", "group_type": "company",
        "conditions": [{"rollout_percentage": 25}, {"rollout_percentage": 100}],
        "variants": [
            {"key": "baseline", "rollout_percentage": 50, "payload": {"copies": 1}},
            {"key": "pilot", "rollout_percentage": 50, "payload": False},
        ],
    },
    {
        "id": 3, "key": "company-plan", "group_type": "company",
        "conditions": [{"properties": [{"key": "plan", "value": "enterprise", "type": "group"}]}],
    },
    {
        "id": 4, "key": "company-key", "group_type": "company",
        "conditions": [{"properties": [{"key": "$group_key", "value": "new-company", "type": "group"}]}],
    },
    {
        "id": 5, "key": "early-exit", "early_exit": True,
        "conditions": [{"rollout_percentage": 0}, {"rollout_percentage": 100}],
    },
    {
        "id": 6, "key": "unsupported-filter",
        "conditions": [{"properties": [{"key": "plan", "operator": "regex", "value": "^enter"}]}],
    },
    {
        "id": 7, "key": "person-plan",
        "conditions": [{"properties": [{"key": "plan", "value": ["enterprise", "pro"], "operator": "in"}]}],
    },
    {"id": 8, "key": "sample", "group_type": "company", "rollout_percentage": 37.5},
    {"id": 9, "key": "workspace-plan", "filters": {"aggregation_group_type_index": 3, "groups": [{
        "properties": [{"type": "group", "operator": "exact", "key": "tier", "value": "business"}],
    }]}},
    {
        "id": 10, "key": "conditional-variants", "group_type": "company",
        "conditions": [
            {"variant": "pilot", "properties": [{"key": "plan", "value": "enterprise"}]},
            {"variant": "baseline"},
        ],
        "variants": [
            {"key": "baseline", "rollout_percentage": 50},
            {"key": "pilot", "rollout_percentage": 50},
        ],
    },
]


def request(origin, path, *, method="GET", data=None, headers=None):
    headers = dict(headers or {})
    if isinstance(data, dict):
        headers["Content-Type"] = "application/json"
        data = json.dumps(data).encode()
    try:
        response = urlopen(Request(origin + path, method=method, data=data, headers=headers), timeout=10)
    except HTTPError as error:
        response = error
    with response:
        return response.status, response.headers, response.read()


def reference(origin):
    samples = {}
    for index in range(24):
        group = f"company-{index}"
        status, _, data = request(origin, "/flags?v=2", method="POST", data={
            "token": PROJECT, "distinct_id": f"user-{index}", "groups": {"company": group},
            "flag_keys_to_evaluate": ["release", "sample"],
        })
        assert status == 200
        result = json.loads(data)
        flags = result["featureFlags"]
        samples[group] = [flags["release"], result["featureFlagPayloads"]["release"], flags["sample"]]
    assert {sample[0] for sample in samples.values()} == {"baseline", "pilot"}
    assert {sample[2] for sample in samples.values()} == {True, False}
    return samples


def verify(binary, sdk, node_package=None):
    history = []
    with tempfile.TemporaryDirectory() as root:
        with socket.socket() as listener:
            listener.bind(("127.0.0.1", 0))
            address = f"127.0.0.1:{listener.getsockname()[1]}"
        upstream = f"http://{address}"
        app = None

        def stop():
            if app is not None and app.poll() is None:
                app.terminate()
                app.wait(timeout=10)

        def start(secret):
            nonlocal app
            stop()
            app = subprocess.Popen([binary], cwd=root, env={
                "PATH": os.environ["PATH"],
                "APP_ADDR": address,
                "POSTHOG_API_KEY": PROJECT,
                "POSTHOG_GROUP_TYPE_0": "company",
                "CLOUDFLARE_PIPELINE_ENDPOINT": proxy_url + "/test/sink",
                "HOGFLARE_REVIEWER_PASSWORD": "review-password",
                "HOGFLARE_LOCAL_FLAG_SECRET": secret,
                "HOGFLARE_FEATURE_FLAGS": json.dumps({"flags": FLAGS, "group_type_mapping": GROUP_MAPPING}),
                "RUST_LOG": "warn",
            })
            for _ in range(100):
                assert app.poll() is None, "Hogflare exited during startup"
                try:
                    assert request(upstream, "/healthz")[0] == 200
                    return
                except URLError:
                    time.sleep(0.05)
            raise AssertionError("Hogflare did not start")

        class Proxy(BaseHTTPRequestHandler):
            def reply(self, status, headers=None, body=b""):
                self.send_response(status)
                for key, value in (headers or {}).items():
                    if key.lower() in ("content-type", "etag", "cache-control", "www-authenticate"):
                        self.send_header(key, value)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def dispatch(self):
                path = urlsplit(self.path).path
                if path == "/test/sink":
                    return self.reply(200)
                if path == "/test/reference":
                    return self.reply(200, {}, json.dumps(samples).encode())
                if path == "/test/requests":
                    return self.reply(200, {}, json.dumps(history).encode())
                if path == "/test/publish" and self.command == "POST":
                    updated = [dict(flag, active=False) if flag["key"] == "published" else flag for flag in FLAGS]
                    return self.reply(*request(upstream, "/feature-flags/api/config", method="PUT",
                        data={"expected_revision": 0, "configuration": {"flags": updated, "group_type_mapping": GROUP_MAPPING}},
                        headers={"Authorization": REVIEWER}))
                if path == "/test/rotate" and self.command == "POST":
                    start(ROTATED_SECRET)
                    return self.reply(200)
                forwarded = {key: value for key, value in self.headers.items()
                    if key.lower() in ("authorization", "content-type", "if-none-match", "user-agent")}
                length = int(self.headers.get("Content-Length", 0))
                try:
                    status, headers, data = request(upstream, self.path, method=self.command,
                        data=self.rfile.read(length) if length else None, headers=forwarded)
                except URLError:
                    return self.reply(503)
                history.append([self.command, path, status, "If-None-Match" in self.headers])
                self.reply(status, headers, data)

            do_GET = do_POST = dispatch

            def log_message(self, *_args):
                pass

        with ThreadingHTTPServer(("127.0.0.1", 0), Proxy) as proxy:
            proxy_url = f"http://127.0.0.1:{proxy.server_port}"
            thread = Thread(target=proxy.serve_forever, daemon=True)
            thread.start()
            try:
                start(SECRET)
                samples = reference(upstream)
                query = "?token=" + PROJECT + "&send_cohorts"
                auth = {"Authorization": f"Bearer {SECRET}"}
                status, headers, data = request(upstream, DEFINITIONS_PATH + query, headers=auth)
                assert status == 200 and headers["Cache-Control"] == "private, no-store"
                assert status == request(upstream, LEGACY_PATH + query, headers=auth)[0]
                assert data == request(upstream, LEGACY_PATH + query, headers=auth)[2]
                assert json.loads(data)["group_type_mapping"] == {"0": "company", **GROUP_MAPPING}
                assert b"\"operator\":\"regex\"" not in data
                etag = headers["ETag"]
                conditional = {**auth, "If-None-Match": etag}
                assert request(upstream, DEFINITIONS_PATH + query, headers=conditional)[0] == 304
                expected_denials = [
                    (query, {}), (query, {"Authorization": f"Bearer {PROJECT}"}),
                    (query, {"Authorization": REVIEWER}), ("?token=phc_other", conditional),
                    ("", conditional), (query + "&token=phc_other", conditional),
                ]
                for path in (DEFINITIONS_PATH, LEGACY_PATH):
                    for target_query, credentials in expected_denials:
                        code, headers, body = request(upstream, path + target_query, headers=credentials)
                        assert code == 401 and headers["Cache-Control"] == "private, no-store"
                        assert "ETag" not in headers and b"published" not in body
                status, _, _ = request(upstream, "/groups", method="POST", data={
                    "api_key": PROJECT, "group_type": "company", "group_key": COMPANY,
                    "properties": {"plan": "enterprise"},
                })
                assert status == 200
                sdk_origin = os.environ.get("HOGFLARE_SDK_TEST_ORIGIN", "http://127.0.0.1")
                sdk_origin += f":{proxy.server_port}"
                test_dir = Path(__file__).parent
                if sdk == "python":
                    script = os.environ.get("HOGFLARE_SDK_PYTHON_SCRIPT", str(Path(__file__).resolve()))
                    command = shlex.split(os.environ.get("HOGFLARE_SDK_PYTHON_COMMAND", sys.executable))
                    args = [script, "--python-sdk", sdk_origin]
                else:
                    script = os.environ.get("HOGFLARE_SDK_NODE_SCRIPT", str(test_dir / "js_client/local_flag_evaluation.cjs"))
                    command = shlex.split(os.environ.get("HOGFLARE_SDK_NODE_COMMAND", "node"))
                    args = [script, sdk_origin, node_package or sdk]
                subprocess.run(command + args, check=True, timeout=90)
                status, headers, _ = request(upstream, DEFINITIONS_PATH + query, headers=conditional)
                assert status == 401 and "ETag" not in headers
                status, headers, data = request(upstream, LEGACY_PATH + query, headers={
                    "Authorization": f"Bearer {ROTATED_SECRET}", "If-None-Match": etag,
                })
                assert status == 200 and headers["ETag"] != etag
                assert next(flag for flag in json.loads(data)["flags"] if flag["key"] == "published")["active"] is False
            finally:
                stop()
                proxy.shutdown()
                thread.join(timeout=5)


def python_sdk(origin):
    from importlib.metadata import version
    from posthog import Posthog

    legacy = version("posthog").startswith("3.")
    auth_argument = "personal_api_key" if legacy else "secret_key"
    warnings.filterwarnings("ignore", category=DeprecationWarning)

    def logs():
        return json.loads(request(origin, "/test/requests")[2])

    def payload(key, distinct_id, value, **context):
        result = client.get_feature_flag_payload(key, distinct_id, match_value=value, **local, **context)
        return json.loads(result) if legacy else result

    client = Posthog(PROJECT, host=origin, poll_interval=1, max_retries=0, **{auth_argument: SECRET})
    local = {"only_evaluate_locally": True, "send_feature_flag_events": False}
    silent = {"send_feature_flag_events": False}
    try:
        client.load_feature_flags()
        path = LEGACY_PATH if legacy else DEFINITIONS_PATH
        assert ["GET", path, 200, False] in logs()
        before = len(logs())
        assert client.get_feature_flag("published", "user", **silent) is True
        assert payload("published", "user", True) == {"message": "enabled"}
        for index, (company, (variant, expected_payload, sample)) in enumerate(json.loads(request(origin, "/test/reference")[2]).items()):
            groups = {"company": company}
            distinct = f"user-{index}"
            assert client.get_feature_flag("release", distinct, groups=groups, **silent) == variant
            assert payload("release", distinct, variant, groups=groups) == expected_payload
            assert client.get_feature_flag("sample", distinct, groups=groups, **silent) is sample
        assert client.get_feature_flag("company-key", "user", groups={"company": "new-company"}, **silent) is True
        assert client.get_feature_flag("company-plan", "user", groups={"company": COMPANY},
            group_properties={"company": {"plan": "enterprise"}}, **silent) is True
        assert client.get_feature_flag("person-plan", "user", person_properties={"plan": "Pro"}, **silent) is True
        assert client.get_feature_flag("workspace-plan", "user", groups={"workspace": "corp"},
            group_properties={"workspace": {"tier": "business"}}, **silent) is True
        if not legacy:
            snapshot = client.evaluate_flags("user", flag_keys=["published", "company-key"],
                groups={"company": "new-company"})
            assert snapshot.is_enabled("company-key", **silent)
            assert snapshot.get_flag_payload("published") == {"message": "enabled"}
        assert all(row[0] == "GET" and row[1] == path for row in logs()[before:])

        before = len(logs())
        assert client.get_feature_flag("company-plan", "user", groups={"company": COMPANY}, **silent) is True
        assert client.get_feature_flag("conditional-variants", "user", groups={"company": COMPANY}, **silent) == "pilot"
        assert client.get_feature_flag("early-exit", "user", **silent) is False
        assert client.get_feature_flag("unsupported-filter", "user", person_properties={"plan": "enterprise"}, **silent) is True
        assert sum(row[0] == "POST" and row[1].rstrip("/") in ("/flags", "/decide") for row in logs()[before:]) >= 4

        if not legacy:
            wait_until(lambda: ["GET", path, 304, True] in logs())
        assert request(origin, "/test/publish", method="POST")[0] == 200
        wait_until(lambda: client.get_feature_flag("published", "user", **local) is False)
        assert request(origin, "/test/rotate", method="POST")[0] == 200
        wait_until(lambda: any(row[:3] == ["GET", path, 401] for row in logs()))
        restart = Posthog(PROJECT, host=origin, poll_interval=1, max_retries=0,
            **{auth_argument: ROTATED_SECRET})
        try:
            restart.load_feature_flags()
            assert restart.get_feature_flag("published", "user", **local) is False
            assert restart.get_feature_flag("company-key", "user", groups={"company": "new-company"}, **local) is True
        finally:
            restart.shutdown()
    finally:
        client.shutdown()
    print(f"Python {version('posthog')} evaluated locally, fell back remotely, and refreshed or denied definitions as expected.")


def wait_until(condition):
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        if condition():
            return
        time.sleep(0.1)
    raise AssertionError("Timed out waiting for the SDK poller")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--binary", type=Path, default=Path("target/debug/hogflare"))
    parser.add_argument("--python-sdk")
    parser.add_argument("--sdk", choices=["all", "python", "posthog-node", "posthog-node-v6"], default="all")
    parser.add_argument("--node-package")
    options = parser.parse_args()
    if options.python_sdk:
        python_sdk(options.python_sdk)
    else:
        sdks = ["posthog-node", "posthog-node-v6", "python"] if options.sdk == "all" else [options.sdk]
        for selected in sdks:
            verify(options.binary.resolve(), selected, options.node_package)
