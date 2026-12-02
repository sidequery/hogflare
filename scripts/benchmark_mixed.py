"""Measure concurrent ingestion, dashboard tile reads and alert evaluation on a dedicated project."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal
import json
from pathlib import Path
import sys
from threading import Barrier
import time
import uuid

from benchmark import add_workload, percentile
from verify_deployment import (
    add_target,
    chart_matches,
    connect,
    recording_visible,
    replay_chunk,
    wait_visible,
)


def distribution(samples):
    return {
        "samples": len(samples),
        "p50": percentile(samples, 0.50),
        "p95": percentile(samples, 0.95),
    }


@dataclass
class Writer:
    started: float
    capture_ack: float
    replay_ack: float
    latencies: dict
    body_bytes: int


def query_queue_ms(path, start, end):
    samples = []
    with Path(path).open() as log:
        for line in log:
            try:
                item = json.loads(line)
            except ValueError:
                continue
            if isinstance(item, dict) and item.get("type") == "hogflare_query_queue":
                acquired = datetime.fromisoformat(item["acquired_utc"])
                if start <= acquired <= end:
                    samples.append(item["queue_us"] / 1000)
    if not samples:
        raise ValueError(
            "No query queue measurements for the mixed interval in the supplied log"
        )
    return distribution(samples)


def run_mixed(client, args, queue_log=None):
    if min(args.requests, args.items, args.replay_items, args.reads, args.writers) < 1:
        raise ValueError("Workload counts must be positive")
    began = datetime.now(timezone.utc)
    run = str(uuid.uuid4())
    event = f"Hogflare mixed load {run}"
    metric = "events.capture_events"
    actor = f"hogflare-mixed-{run}"
    query = {"event_name": event, "distinct_id": actor, "metric": metric}
    scope = {"api_key": client.project}
    saved, _, _ = client.request(
        "/analytics/api/insights",
        query=scope,
        reviewer=True,
        payload={"name": event, "query": query},
    )
    rule = {
        "name": event,
        "period": "hour",
        "operator": "below",
        "threshold": 1,
        "enabled": False,
    }
    alert = f"/analytics/api/insights/{saved['id']}/alerts/test"
    sessions = [str(uuid.uuid4()) for _ in range(args.writers)]
    start_ms = int(time.time() * 1000) - args.requests * (args.replay_items + 2)

    def capture(session, count):
        return client.request(
            "/batch/",
            payload={
                "api_key": client.project,
                "batch": [
                    {
                        "uuid": str(uuid.uuid4()),
                        "event": event,
                        "distinct_id": actor,
                        "properties": {"$session_id": session, "synthetic": True},
                    }
                    for _ in range(count)
                ],
            },
        )

    # Fresh data lets the alert evaluator execute its scalar query for the last closed hour.
    capture(sessions[0], 1)
    warm = wait_visible(
        lambda budget: chart_matches(client, actor, event, 1, budget),
        time.monotonic(),
        args.timeout,
        args.poll,
    )

    def dashboard():
        # A count tile in the dashboard requests both panels concurrently.
        def panel(name):
            data, _, _ = client.request(
                "/analytics/api/charts",
                query={**query, "panel": name},
                reviewer=True,
                timeout=args.timeout,
            )
            if not isinstance(data.get(name), list):
                raise RuntimeError(f"Dashboard {name} panel missing")

        with ThreadPoolExecutor(max_workers=2) as pool:
            list(pool.map(panel, ("summary", "series")))

    def evaluate():
        data, _, _ = client.request(
            alert, payload=rule, reviewer=True, timeout=args.timeout
        )
        if data.get("state") not in ("clear", "breached"):
            raise RuntimeError(f"Alert evaluation returned {data.get('state')}")

    def sample(operation, gate=None):
        if gate:
            gate.wait()
        readings = []
        for _ in range(args.reads):
            begin = time.monotonic()
            operation()
            readings.append((begin, time.monotonic()))
        return readings

    def timings(readings):
        return distribution([(end - begin) * 1000 for begin, end in readings])

    readers = {"dashboard": dashboard, "alert": evaluate}
    isolated = {name: timings(sample(operation)) for name, operation in readers.items()}
    gate = Barrier(args.writers + len(readers))

    def write(session):
        gate.wait()
        ingest = {"capture": [], "replay": []}
        body_bytes = 0
        begin = time.monotonic()
        for sequence in range(args.requests):
            _, ms, size = capture(session, args.items)
            capture_ack = time.monotonic()
            ingest["capture"].append(ms)
            body_bytes += size
            chunk = replay_chunk(
                client.project,
                actor,
                session,
                start_ms + sequence * (args.replay_items + 2),
                args.replay_items,
                sequence,
            )
            _, ms, size = client.request("/s/", payload=chunk)
            ingest["replay"].append(ms)
            body_bytes += size
        return Writer(begin, capture_ack, time.monotonic(), ingest, body_bytes)

    requests = args.requests * args.writers
    events = requests * args.items

    def recording(index):
        def visible(budget):
            return recording_visible(
                client,
                sessions[index],
                args.requests,
                args.requests * args.replay_items + 2,
                budget,
            )

        return wait_visible(
            visible,
            writers[index].replay_ack,
            args.timeout,
            args.poll,
            allow_missing=True,
        )

    started = datetime.now(timezone.utc)
    with ThreadPoolExecutor(max_workers=gate.parties + 1) as pool:
        writes = [pool.submit(write, session) for session in sessions]
        reads = {
            name: pool.submit(sample, operation, gate)
            for name, operation in readers.items()
        }
        writers = [job.result() for job in writes]
        first_write = min(row.started for row in writers)
        last_write = max(row.replay_ack for row in writers)
        seconds = last_write - first_write
        charts = pool.submit(
            wait_visible,
            lambda budget: chart_matches(client, actor, event, events + 1, budget),
            max(row.capture_ack for row in writers),
            args.timeout,
            args.poll,
        )
        recordings = list(pool.map(recording, range(args.writers)))
        chart = charts.result()
        observations = {name: job.result() for name, job in reads.items()}
    finished = datetime.now(timezone.utc)
    queries = (
        warm["query_attempts"]
        + chart["query_attempts"]
        + sum(r["query_attempts"] for r in recordings)
    )
    return {
        "run_id": run,
        "insight_id": saved["id"],
        "setup_started_utc": began.isoformat(),
        "mixed_started_utc": started.isoformat(),
        "finished_utc": finished.isoformat(),
        "writers": args.writers,
        "distinct_ids": 1,
        "sessions": len(sessions),
        "capture_events": events,
        "recording_chunks": requests,
        "capture_events_including_setup": events + 1,
        "rrweb_events": requests * args.replay_items + 2 * args.writers,
        "ingest_seconds": round(seconds, 3),
        "ingest_requests_per_second": round(2 * requests / seconds, 2),
        "product_events_per_second": round(events / seconds, 2),
        "replay_chunks_per_second": round(requests / seconds, 2),
        "encoded_ingest_bytes": sum(row.body_bytes for row in writers),
        "ingest_ms": {
            kind: distribution([ms for row in writers for ms in row.latencies[kind]])
            for kind in ("capture", "replay")
        },
        "isolated_read_ms": isolated,
        "mixed_read_ms": {
            name: {
                **timings(rows),
                "samples_overlapping_ingest": sum(
                    a < last_write and b > first_write for a, b in rows
                ),
            }
            for name, rows in observations.items()
        },
        "visibility_after_ack": {"chart": chart, "recordings": recordings},
        "http_requests_including_setup": 2 + 2 * requests + 6 * args.reads + queries,
        "query_queue_ms": query_queue_ms(queue_log, started, finished)
        if queue_log
        else None,
        "incremental_usd_per_million_capture_events": None,
    }


def account(args):
    report = json.loads(args.report.read_text())
    report = report.get("mixed", report)
    if args.queue_log:
        report["query_queue_ms"] = query_queue_ms(
            args.queue_log,
            datetime.fromisoformat(report["mixed_started_utc"]),
            datetime.fromisoformat(report["finished_utc"]),
        )
    if args.billing:
        usage = json.loads(args.billing.read_text(), parse_float=Decimal)
        if usage.get("run_id") != report["run_id"] or not usage.get("line_items"):
            raise ValueError(
                "Billing input needs the report run_id and measured line_items"
            )
        total = Decimal(0)
        for item in usage["line_items"]:
            # Deltas must already exclude unrelated usage and account for plan allowances.
            before, after, rate = (
                Decimal(str(item[key])) for key in ("before", "after", "usd_per_unit")
            )
            if (
                not all(v.is_finite() and v >= 0 for v in (before, after, rate))
                or after < before
            ):
                raise ValueError(
                    "Billing counters and rates must be finite, nonnegative and monotonic"
                )
            total += (after - before) * rate
        report["billing_line_items"] = usage["line_items"]
        report["incremental_usd"] = total
        report["incremental_usd_per_million_capture_events"] = (
            total * 1_000_000 / report["capture_events_including_setup"]
        )
    return report


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    run = commands.add_parser("run")
    add_target(run)
    add_workload(run)
    run.add_argument(
        "--writers",
        type=int,
        default=2,
        help="Concurrent ingestion streams for the shared synthetic actor",
    )
    report = commands.add_parser(
        "account",
        help="Attach queue measurements or deployment billing deltas to a saved result",
    )
    report.add_argument("report", type=Path)
    report.add_argument(
        "--queue-log", type=Path, help="Raw query service stderr from the run"
    )
    report.add_argument(
        "--billing",
        type=Path,
        help="Measured provider counters and effective unit rates",
    )
    args = parser.parse_args()
    try:
        result = (
            account(args)
            if args.command == "account"
            else run_mixed(connect(args), args)
        )
        print(json.dumps(result, indent=2, default=str))
    except (ValueError, ArithmeticError, KeyError, RuntimeError, OSError) as err:
        print(f"Mixed benchmark failed: {err}", file=sys.stderr)
        sys.exit(1)
