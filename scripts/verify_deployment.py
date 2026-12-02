"""Send a first event with the pinned official SDK, then qualify chart and replay reads."""

import argparse
import base64
import json
import os
import subprocess
import sys
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode, urlsplit
from urllib.request import HTTPRedirectHandler, Request, build_opener


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


class RequestFailure(RuntimeError):
    def __init__(self, path, status):
        self.status = status
        super().__init__(f"{path} returned HTTP {status}")


class Client:
    @staticmethod
    def origin(base):
        url = urlsplit(base)
        if (
            url.scheme not in ("https", "http")
            or not url.hostname
            or url.username
            or url.password
            or url.path not in ("", "/")
            or url.query
            or url.fragment
        ):
            raise ValueError(
                "Supply the origin of the deployment, without credentials, path, or query"
            )
        if url.scheme == "http" and url.hostname not in (
            "localhost",
            "127.0.0.1",
            "::1",
        ):
            raise ValueError("Use HTTPS for a remote deployment")
        return base.rstrip("/")

    def __init__(self, base, project, password, *, admin_origin=None, access_headers=None):
        self.base = self.origin(base)
        self.admin_origin = self.origin(admin_origin) if admin_origin else self.base
        self.access_headers = access_headers or {}
        self.project = project
        self.auth = (
            ("Basic " + base64.b64encode(f"reviewer:{password}".encode()).decode())
            if password
            else None
        )
        self.opener = build_opener(NoRedirect())

    def request(self, path, *, payload=None, query=None, reviewer=False, timeout=30):
        origin = self.admin_origin if reviewer else self.base
        endpoint = origin + path + ("?" + urlencode(query) if query else "")
        body = json.dumps(payload, separators=(",", ":")).encode() if payload is not None else None
        headers = {"Accept": "application/json"}
        if body is not None:
            headers["Content-Type"] = "application/json"
        if reviewer and self.auth:
            headers["Authorization"] = self.auth
        if reviewer:
            headers.update(self.access_headers)
        start = time.perf_counter()
        try:
            with self.opener.open(
                Request(endpoint, data=body, headers=headers), timeout=timeout
            ) as response:
                raw = response.read()
        except HTTPError as err:
            raise RequestFailure(path, err.code) from err
        latency_ms = (time.perf_counter() - start) * 1000
        return (json.loads(raw) if raw else None), latency_ms, len(body or b"")


def add_target(parser):
    parser.add_argument(
        "--admin-origin",
        help="Explicit reviewer origin when Cloudflare Access fronts a separate hostname",
    )
    parser.add_argument(
        "--base-url",
        required=True,
        help="Explicit Hogflare origin to receive synthetic traffic",
    )
    parser.add_argument(
        "--timeout",
        type=float,
        default=660,
        help="Maximum seconds to wait for each warehouse read (default 660)",
    )
    parser.add_argument(
        "--poll", type=float, default=5, help="Seconds between warehouse visibility queries"
    )


def connect(args):
    if args.timeout <= 0 or args.poll <= 0:
        raise ValueError("--timeout and --poll must be positive")
    key = os.environ.get("HOGFLARE_PROJECT_KEY")
    if not key:
        raise ValueError("Set HOGFLARE_PROJECT_KEY to the target project capture key")
    access_id = os.environ.get("CF_ACCESS_CLIENT_ID")
    access_secret = os.environ.get("CF_ACCESS_CLIENT_SECRET")
    if bool(access_id) != bool(access_secret):
        raise ValueError("Configure both CF_ACCESS_CLIENT_ID and CF_ACCESS_CLIENT_SECRET")
    headers = (
        {"CF-Access-Client-Id": access_id, "CF-Access-Client-Secret": access_secret}
        if access_id
        else {}
    )
    return Client(
        args.base_url,
        key,
        os.environ.get("HOGFLARE_REVIEWER_PASSWORD"),
        admin_origin=args.admin_origin,
        access_headers=headers,
    )


def wait_visible(check, accepted_at, timeout, interval, *, allow_missing=False):
    deadline = time.monotonic() + timeout
    attempts = 0
    while True:
        attempts += 1
        try:
            present, query_ms = check(max(0.001, deadline - time.monotonic()))
        except RequestFailure as err:
            if not (allow_missing and err.status == 404):
                raise
            present = False
        if present:
            return {
                "observed_after_ack_ms": round((time.monotonic() - accepted_at) * 1000, 1),
                "successful_query_ms": round(query_ms, 1),
                "query_attempts": attempts,
            }
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError(f"No matching data within {timeout:g}s ({attempts} queries)")
        time.sleep(min(interval, remaining))


def chart_matches(client, actor, event, total, timeout):
    data, ms, _ = client.request(
        "/analytics/api/charts",
        reviewer=True,
        timeout=timeout,
        query={
            "panel": "summary",
            "distinct_id": actor,
            "event_name": event,
            "metric": "events.capture_events",
        },
    )
    count = next(
        row["value"] for row in data["summary"] if row["semantic_ref"] == "events.capture_events"
    )
    return count == total, ms


def events_visible(client, actor, event, timeout):
    data, ms, _ = client.request(
        "/replay/api/events",
        reviewer=True,
        timeout=timeout,
        query={"distinct_id": actor, "event_name": event, "limit": 1},
    )
    return any(row["distinct_id"] == actor and row["event"] == event for row in data["events"]), ms


def recording_visible(client, session, chunks, event_count, timeout):
    data, ms, _ = client.request(f"/replay/api/sessions/{session}", reviewer=True, timeout=timeout)
    detail = data["session"]
    return (
        detail["session_id"] == session
        and detail["chunk_count"] == chunks
        and len(data["events"]) == event_count
        and any(row.get("type") == 2 for row in data["events"])
    ), ms


def replay_chunk(project, actor, session, timestamp_ms, size, sequence=0):
    if sequence == 0:
        node = {
            "type": 0,
            "id": 1,
            "childNodes": [
                {
                    "type": 2,
                    "id": 2,
                    "tagName": "html",
                    "attributes": {},
                    "childNodes": [
                        {
                            "type": 2,
                            "id": 3,
                            "tagName": "body",
                            "attributes": {},
                            "childNodes": [
                                {"type": 3, "id": 4, "textContent": "Hogflare qualification"}
                            ],
                        }
                    ],
                }
            ],
        }
        items = [
            {
                "type": 4,
                "timestamp": timestamp_ms,
                "data": {"href": "https://fixture.invalid/checkout", "width": 800, "height": 600},
            },
            {
                "type": 2,
                "timestamp": timestamp_ms + 1,
                "data": {"node": node, "initialOffset": {"left": 0, "top": 0}},
            },
        ]
    else:
        items = []
    for i in range(size):
        items.append(
            {
                "type": 3,
                "timestamp": timestamp_ms + 2 + i,
                "data": {"source": 2, "type": 2, "id": 3, "x": i % 800, "y": i % 600},
            }
        )
    return {
        "event": "$snapshot_items",
        "api_key": project,
        "distinct_id": actor,
        "timestamp": datetime.fromtimestamp(timestamp_ms / 1000, timezone.utc).isoformat(),
        "properties": {"$session_id": session, "$window_id": session, "$snapshot_items": items},
    }


def verify(client, timeout, poll):
    run = str(uuid.uuid4())
    actor, event = f"hogflare-canary-{run}", "Hogflare qualification event"
    stage = "liveness"
    # Backdate a tiny, complete recording around the SDK event so seeking is testable
    # independently of wall time spent flushing or waiting for the warehouse.
    recording_start_ms = int(time.time() * 1000) - 3000
    occurred_at = datetime.fromtimestamp(
        (recording_start_ms + 1000) / 1000, timezone.utc
    ).isoformat(timespec="milliseconds")
    result = {"run_id": run, "stages": {}}
    try:
        health, ms, _ = client.request("/healthz")
        if health.get("status") != "ok":
            raise RuntimeError("Unexpected health status")
        result["stages"][stage] = {"query_ms": round(ms, 1)}
        stage = "sdk_capture"
        start = time.monotonic()
        # SDK process receives only synthetic identifiers and the public capture key.
        script = Path(__file__).with_name("verify_deployment_sdk.mjs")
        env = {
            k: v
            for k, v in os.environ.items()
            if k in ("PATH", "HOME", "TMPDIR", "SystemRoot", "NODE_EXTRA_CA_CERTS")
        }
        env["HOGFLARE_PROJECT_KEY"] = client.project
        subprocess.run(
            ["bun", str(script), client.base, actor, event, run, occurred_at],
            env=env,
            check=True,
            timeout=45,
            stdout=sys.stderr,
        )
        accepted = time.monotonic()
        result["stages"][stage] = {"sdk_process_ms": round((accepted - start) * 1000, 1)}
        stage = "warehouse_event"
        result["stages"][stage] = wait_visible(
            lambda budget: events_visible(client, actor, event, budget), accepted, timeout, poll
        )
        stage = "analytics_chart"
        result["stages"][stage] = wait_visible(
            lambda budget: chart_matches(client, actor, event, 1, budget), accepted, timeout, poll
        )
        stage = "recording_capture"
        chunk = replay_chunk(client.project, actor, run, recording_start_ms, 1)
        chunk["properties"]["$snapshot_items"][-1]["timestamp"] = recording_start_ms + 2000
        _, ms, size = client.request("/s/", payload=chunk)
        accepted = time.monotonic()
        result["stages"][stage] = {"ingest_ms": round(ms, 1), "payload_bytes": size}
        stage = "replay_detail"
        result["stages"][stage] = wait_visible(
            lambda budget: recording_visible(client, run, 1, 3, budget),
            accepted,
            timeout,
            poll,
            allow_missing=True,
        )
        stage = "event_to_replay"
        detail, ms, _ = client.request(
            f"/replay/api/sessions/{run}", reviewer=True, query={"event_at": occurred_at}
        )
        product_event = next(
            (
                e
                for e in detail["product_events"]
                if e["event"] == event and e["distinct_id"] == actor
            ),
            None,
        )
        if (
            detail.get("replay_anchor_ms") != 1000
            or not product_event
            or product_event["replay_anchor_ms"] != 1000
        ):
            raise RuntimeError("SDK event did not resolve to the expected 1s playback position")
        result["stages"][stage] = {"query_ms": round(ms, 1), "anchor_ms": 1000}
    except (
        RuntimeError,
        ValueError,
        OSError,
        URLError,
        subprocess.SubprocessError,
        KeyError,
        StopIteration,
    ) as err:
        result["failed_stage"], result["error"] = stage, str(err) or type(err).__name__
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    add_target(parser)
    args = parser.parse_args()
    result = verify(connect(args), args.timeout, args.poll)
    print(json.dumps(result, indent=2))
    sys.exit(int("failed_stage" in result))
