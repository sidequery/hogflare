"""Measure ordinary capture and recording chunks independently against one Hogflare deployment."""

import argparse
import json
import math
import sys
import time
import uuid

from verify_deployment import (
    add_target,
    chart_matches,
    connect,
    recording_visible,
    replay_chunk,
    wait_visible,
)


def percentile(values, fraction):
    return round(sorted(values)[max(0, math.ceil(len(values) * fraction) - 1)], 2)


def workload(client, name, args):
    run = str(uuid.uuid4())
    actor = f"hogflare-benchmark-{run}"
    event = "Hogflare benchmark event"
    requests = args.requests
    items = args.items if name == "ordinary" else args.replay_items
    latencies, ingress_bytes = [], 0
    epoch = int(time.time() * 1000) - requests * (items + 2)
    for sequence in range(requests):
        if name == "ordinary":
            path = "/batch/"
            payload = {
                "api_key": client.project,
                "batch": [
                    {
                        "uuid": str(uuid.uuid4()),
                        "event": event,
                        "distinct_id": actor,
                        "properties": {
                            "$session_id": run,
                            "sequence": sequence * items + i,
                            "synthetic": True,
                        },
                    }
                    for i in range(items)
                ],
            }
        else:
            path = "/s/"
            payload = replay_chunk(
                client.project, actor, run, epoch + sequence * (items + 2), items, sequence
            )
        _, ingest_ms, nbytes = client.request(path, payload=payload)
        latencies.append(ingest_ms)
        ingress_bytes += nbytes
    ack = time.monotonic()
    if name == "ordinary":

        def check(budget):
            return chart_matches(client, actor, event, requests * items, budget)
    else:

        def check(budget):
            return recording_visible(client, run, requests, requests * items + 2, budget)

    observation = wait_visible(check, ack, args.timeout, args.poll, allow_missing=name == "replay")
    # The discovery query can be a cold read. Separate it from repeated query latency.
    reads = []
    for _ in range(args.reads):
        still_visible, ms = check(args.timeout)
        if not still_visible:
            raise RuntimeError("Previously visible data disappeared during query sampling")
        reads.append(ms)
    return {
        "workload": name,
        "run_id": run,
        "ingest_requests": requests,
        "encoded_request_body_bytes": ingress_bytes,
        "capture_events": requests * items if name == "ordinary" else 0,
        "recording_chunks": requests if name == "replay" else 0,
        "rrweb_events": requests * items + 2 if name == "replay" else 0,
        "ingest_ms": {"p50": percentile(latencies, 0.50), "p95": percentile(latencies, 0.95)},
        "warehouse_visibility": observation,
        "query_samples": len(reads),
        "visible_query_ms": {"p50": percentile(reads, 0.50), "p95": percentile(reads, 0.95)},
        "reviewer_http_requests": observation["query_attempts"] + len(reads),
        "durable_object_requests": None,
        "billable_storage_bytes": None,
        "compute_cost": None,
    }


def add_workload(parser):
    parser.add_argument(
        "--requests", type=int, default=20, help="Serial ingest requests per workload"
    )
    parser.add_argument("--items", type=int, default=16, help="Product events per ordinary batch")
    parser.add_argument(
        "--replay-items", type=int, default=256, help="rrweb interactions per recording chunk"
    )
    parser.add_argument(
        "--reads", type=int, default=5, help="Repeated reads after all rows become visible"
    )


def run_benchmark(client, args):
    if min(args.requests, args.items, args.replay_items, args.reads) < 1:
        raise ValueError("--requests, --items, --replay-items, and --reads must each be positive")
    return [workload(client, name, args) for name in ("ordinary", "replay")]


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    add_target(parser)
    add_workload(parser)
    args = parser.parse_args()
    try:
        print(json.dumps(run_benchmark(connect(args), args), indent=2))
    except (ValueError, RuntimeError, OSError) as err:
        print(f"Benchmark failed: {err}", file=sys.stderr)
        sys.exit(1)
