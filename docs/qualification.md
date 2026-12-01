# Qualifying a Hogflare deployment

## First event

Set `HOGFLARE_PROJECT_KEY` to the configured public SDK project key and `HOGFLARE_REVIEWER_PASSWORD` to the operator's reviewer credential. Run from the repository with Bun, the locked `tests/js_client` dependencies and Python 3.11+ available.

```sh
uv run --no-project scripts/verify_deployment.py --base-url https://hogflare.example.com
```

The canary writes one synthetic event from the pinned official Node SDK, then looks up that exact run in the event feed and expects one event in the same summary endpoint used by the dashboard. It also submits one synthetic rrweb chunk to `/s/` and requires the corresponding session ID, chunk count, and decoded full snapshot in the reviewer API. The event occurs exactly one second into the two-second recording. The event link and its timeline entry must both resolve to that position. It prints a JSON record and exits nonzero at the failing stage. The run uses a new UUID for each actor and session. Synthetic rows remain in the target project's warehouse and follow its retention settings. Use a dedicated project for routine qualification. A first successful response from the capture endpoint alone does not complete the check.

`--timeout` bounds each visibility check (default 660 seconds); set it above the pipeline roll interval and the expected query latency. `--poll` controls the sampling interval (default 5 seconds). Visibility times include the read that first observes the data. An earlier stage can delay a later stage's first observation. Basic reviewer credentials go only to the explicitly supplied origin, and redirects fail closed.

## Ordinary vs. replay load

```sh
uv run --no-project scripts/benchmark.py --base-url https://hogflare.example.com --requests 100 --items 20 --replay-items 256 --reads 20
```

Both workloads issue the selected number of serial ingest requests for a single synthetic actor/session. Each ordinary request contains `--items` events in one legacy SDK batch. Each replay request contains one chunk with `--replay-items` rrweb interactions; the first also contains playback metadata and a full snapshot. Every run generates fresh IDs. These controlled, uncompressed inputs measure the effects of batching and chunk sizes. Calibrate both to representative production payloads before drawing capacity or cost conclusions.

The JSON result reports product events, rrweb events, recording chunks, encoded JSON request-body bytes, ingest p50/p95, read attempts, time from last acknowledgment until all expected rows are visible, and p50/p95 for subsequent reads. Ordinary visibility requires an exact filtered chart count. Replay visibility requires the exact decoded session and counts. Percentiles use nearest rank. Ingest timings include client-to-server transport and reading the response body. Initial visibility latency includes polling and query time. The repeated reads measure a warmed query path.

For a cost estimate, run each workload alone in an otherwise idle project and record provider counters immediately before and after it:

| Quantity | Basis |
| --- | --- |
| Worker requests | The script counts ingest and reviewer requests. Add retries and any unrelated traffic from provider metrics. |
| Durable Object requests and duration | Use deployment-specific object counters for the run interval. Warm identity updates and creating new people may have different costs. |
| Pipeline and Iceberg storage | Measure the new Parquet and metadata objects after the pipeline flush; include person snapshots. Multiply retained bytes by retention duration. |
| Warehouse reads and query service compute | Measure provider query bytes/requests and service runtime over the same interval. Include query retries. |

`null` means an unobserved billing input. Request-body bytes are an input to ingestion, not an estimate of stored bytes. Apply the operator's current plan and region rates to measured billing units; the harness does not assume prices.

## Local round trip

```sh
mbx build --locked --bin hogflare --bin query_service
uv run --script scripts/verify_deployment_local.py --browser-check
```

The local runner starts freshly built API and query service binaries, the SDK canary, and two workloads on ephemeral loopback ports. It also checks issue grouping, release-aware source maps, and resolving an issue. Its synthetic pipeline appends real emitted rows to temporary NDJSON files. The query service reads them through typed DuckDB views and the shipped analytics models. Replay SQL runs against the same data with local definitions of the Basin JSON accessors. These measurements exercise the native services and report local HTTP times. Production Worker, Durable Object, Pipeline, Iceberg and billing behavior require a separate run against a configured deployment. `--browser-check` uses the Playwright package and Chromium configured for the existing JS test suite. It also verifies saving and reopening an insight, choosing its contributor, and opening the exact replay moment. A second browser records a cross-origin page with the official PostHog SDK, seeks to a recorded DOM change in the shipped player, and reopens that moment from the copied link. Temporary services and files are removed on exit. Supply `--keep-open` to inspect the seeded local UI with the fixed fixture login `reviewer` / `local-qualification`.
