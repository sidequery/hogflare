# Qualifying a Hogflare deployment

## First event

Set `HOGFLARE_PROJECT_KEY` to the public SDK project key. For the admin hostname, set `CF_ACCESS_CLIENT_ID` and `CF_ACCESS_CLIENT_SECRET` for an admitted service token. Legacy Basic-auth deployments can set `HOGFLARE_REVIEWER_PASSWORD`. Run from the repository with Bun, the locked `tests/js_client` dependencies and Python 3.11+ available.

```sh
uv run --no-project scripts/verify_deployment.py --base-url https://capture.example.com --admin-origin https://admin.example.com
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

## Mixed ingestion, dashboards and alerts

Use a dedicated project. Each run persists one saved insight, one seed event and synthetic capture and recording rows. Each writer alternates ordinary batches and rrweb chunks for its own session. All writers share one actor to exercise concurrent identity updates. Two readers start with the writers. One opens the summary and trend queries for a dashboard tile in parallel. The other previews a saved insight alert against a closed hour using the real freshness and scalar queries. Each reader performs the same number of isolated observations before the mixed run. Alert previews do not create a rule or send a webhook.

```sh
uv run --no-project scripts/benchmark_mixed.py run \
  --base-url https://capture.example.com --admin-origin https://admin.example.com \
  --writers 4 --requests 80 --items 10 --replay-items 16 --reads 24 > mixed.json
```

Set `HOGFLARE_PROJECT_KEY` to the capture key. For a service-authenticated Cloudflare Access deployment, set `CF_ACCESS_CLIENT_ID` and `CF_ACCESS_CLIENT_SECRET` to the publisher service token permitted by the admin application. Admin credentials are sent only on reviewer requests to the specified admin origin. The client rejects redirects. On a single-origin deployment, omit `--admin-origin`.

The result includes achieved ingest throughput, payload bytes, per-request p50 and p95, dashboard and alert latency, and the number of observations that overlapped ingestion. Exact-count probes measure time from the final ordinary acknowledgment until the full chart count appears and from each session’s final chunk acknowledgment until its entire recording can be decoded. These are upper bounds that include read and polling time. Read timings include transport and execution. The isolated and mixed phases can differ in cache warmth and data volume.

Enable `HOGFLARE_QUERY_QUEUE_TIMINGS=1` on the native query service to emit one JSON line per acquired interpreter lock. Collect raw stderr from every replica during the run with synchronized clocks. The report aggregates lock wait from the mixed start through final visibility and completion of the readers. A dedicated project and query service isolate its queue measurements from unrelated work.

The local fixture records those timings automatically.

```sh
uv run --script scripts/verify_deployment_local.py --mixed-only --writers 4 --requests 80 --items 10 --replay-items 16 --reads 24
```

To attach production measurements after billing data arrives, save the provider deltas and effective rates for the whole run in a JSON object with a matching `run_id` and a `line_items` array. Each item has a descriptive `meter` and numeric `before`, `after` and `usd_per_unit` values. Include Worker requests and CPU, Durable Object requests, duration and storage, Pipelines, R2 and catalog operations, retained storage at the stated horizon, and query-service compute as applicable. Include the settled asynchronous work. Use separate items when billing tiers change. Document the provider, unit, measurement window and any baseline subtraction with each item.

```sh
uv run --no-project scripts/benchmark_mixed.py account mixed.json \
  --queue-log query.stderr --billing billing.json
```

The incremental cost per million ordinary events is the sum of each measured counter delta multiplied by its effective unit price, normalized by all ordinary events including the seed. It includes the recording, setup and reading overhead at the selected mix. It excludes charges missing from the supplied line items. The raw run leaves cost unset.

## Local round trip

```sh
mbx build --locked --bin hogflare --bin query_service
uv run --script scripts/verify_deployment_local.py --browser-check
```

The local runner starts freshly built API and query service binaries, the SDK canary, and two workloads on ephemeral loopback ports. It also checks issue grouping, release-aware source maps, and resolving an issue. Its synthetic pipeline appends real emitted rows to temporary NDJSON files. The query service reads them through typed DuckDB views and the shipped analytics models. Replay SQL runs against the same data with local definitions of the Basin JSON accessors. These measurements exercise the native services and report local HTTP times. Production Worker, Durable Object, Pipeline, Iceberg and billing behavior require a separate run against a configured deployment. `--browser-check` uses the Playwright package and Chromium configured for the existing JS test suite. It also verifies saving and reopening an insight, choosing its contributor, and opening the exact replay moment. A second browser records a cross-origin page with the official PostHog SDK, seeks to a recorded DOM change in the shipped player, and reopens that moment from the copied link. Temporary services and files are removed on exit. Supply `--keep-open` to inspect the seeded local UI with the fixed fixture login `reviewer` / `local-qualification`.
