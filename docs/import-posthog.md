# Import Existing PostHog Data

Hogflare includes a host-side importer for backfilling an existing PostHog project into the same Cloudflare Pipeline sink used by the Worker. It reads PostHog's private API with a personal API key, then writes normalized rows to the pipeline:

- persons as `$identify` event rows and, when configured, `PersonPipelineRecord` snapshots
- groups as `$groupidentify` rows
- historical events from HogQL with original `timestamp`, `created_at`, and PostHog event `uuid` when available

By default the importer writes historical rows directly to the pipeline. For a migration that will receive live SDK traffic, use `--hydrate-live` to seed the Worker’s person and group Durable Objects from the same source records.

## Live identity cutover

Set `POSTHOG_API_KEY` on the Worker to the destination project and configure its `HOGFLARE_IMPORT_TOKEN` secret. Pass the same secret to the importer through its environment. Set `IMPORT_LIVE_URL` to the Worker’s HTTPS origin and `HOGFLARE_API_KEY` to the destination project token. Local fixtures also support HTTP on loopback. Use the import secret only on the importer and Worker.

For an Access deployment, use the admin hostname for `IMPORT_LIVE_URL`. Set `CF_ACCESS_CLIENT_ID` and `CF_ACCESS_CLIENT_SECRET` on the importer to a service token admitted by the admin application's Service Auth policy. Add its client ID to the destination's `HOGFLARE_ACCESS_PUBLISHER_SERVICE_TOKENS`. Both live identity modes send the Access pair to this origin and also authenticate the identity request with the existing import secret. The optional flag check sends the Access pair and the SDK project token. Destination requests refuse redirects.

1. Run `import_posthog --hydrate-live` with the normal source and target settings. Each person keeps their source person key, distinct IDs, creation time when present, and properties. Numeric IDs remain local to each store. Group properties are installed under their type and key. Both the SDK and the flag evaluator use these records on their next request.
2. Run `import_posthog --verify-live` immediately before switching SDK hosts. Verification reads the source persons and groups again, resolves every alias on the destination, checks the stored person key and source properties, and compares group properties. This mode leaves the destination unchanged and skips historical events. The final count reports the number of persons and groups verified.
3. Switch the SDK to the Worker once both passes complete. Revoke the import secret when migration is complete.

To compare rollouts, point `IMPORT_FLAG_EXPECTATIONS_FILE` at a local JSON file containing sampled assignments from the source project before running `--verify-live`. The importer evaluates the same IDs and groups through the destination SDK flags endpoint using the hydrated properties. Missing flags and changed variants fail verification.

```json
[
  { "distinct_id": "member-1", "groups": { "company": "acme" }, "expected": { "beta-access": true, "checkout": "control" } }
]
```

Use a destination with no overlapping live identities for the initial import. Identity conflicts return HTTP 409 and stop the import. Existing person and group properties are preserved. A retry can finish partially installed aliases without overwriting newer live edits. Re-run verification after any interruption. The check covers the records selected by import limits and offsets. Group membership on future captures still comes from the SDK’s `$groups` context.

## Saved insights and dashboards

`import_posthog --saved-analytics` reads a PostHog project and creates named insights and dashboards in Hogflare. This mode needs Python 3.9+ on the import host, the source project's numeric `POSTHOG_PROJECT_ID`, `POSTHOG_HOST`, and a `POSTHOG_PERSONAL_API_KEY` with project, insight and dashboard read access. It can run independently from the pipeline backfill. Source API shapes are documented in [PostHog insights](https://posthog.com/docs/api/insights) and [PostHog dashboards](https://posthog.com/docs/api/dashboards).

1. Run `import_posthog --saved-analytics --dry-run > migration-plan.json`. This reads every page of saved insights and dashboards the key can see, including insights referenced only by a dashboard tile. Each row gives the source ID and the destination ID and link for a supported definition, or the reason it needs attention.
2. Configure the destination admin `IMPORT_LIVE_URL`, `HOGFLARE_API_KEY`, and Access service token as described above. For a native deployment using HTTP Basic authentication, set `HOGFLARE_REVIEWER_PASSWORD`. Saved analytics use the reviewer APIs and do not require the identity import secret.
3. Run `import_posthog --saved-analytics > migration-result.json`. The importer saves definitions before dashboards, preserves the tile sequence returned by PostHog and reuses a shared insight across boards. A board with an unsupported, missing, conflicting or duplicate insight, a non-insight tile, a saved filter override, or more than 32 tiles is reported for manual migration in its entirety. Supported standalone insights are still imported.
4. After the historical event and identity backfill, run `import_posthog --saved-analytics --verify > migration-check.json`. Verification reads both systems and compares saved names, query definitions and ordered tile references. Open the destination links against the same warehouse dates to compare results. Source permissions, sharing links, alert subscriptions, cached chart results, styling and grid dimensions do not transfer. All destination objects inherit the project's reviewer access.

Both current `query` records and historical `filters` records are recognized. The strict mapping supports a line trend on one named capture event, with total event count or unique people, one optional exact string event-property constraint and one optional event-property breakdown. It supports UTC projects with daily, monthly or Monday-start weekly buckets. Inclusive absolute UTC dates, all-time trends and relative ranges of up to 366 preceding UTC days are supported. For example, `-7d` begins at UTC midnight seven days ago and includes today. Relative windows continue to advance. The destination computes unique people from the backfilled identity links and applies its own breakdown limit.

For funnels and retention, a strict run explains the measurement difference and skips the definition. Add `--translate-behavioral` to the plan, import and verification commands to explicitly translate a supported behavioral definition. Each translated report entry includes the difference and a link to the resulting analysis.

| Source definition | Hogflare behavior |
| --- | --- |
| Ordered 2–10 step person funnel on named events, an optional exact event-property constraint per step, whole-hour/day/week conversion window up to 90 days | Uses the first entry in the range and counts conversion only after the full window elapses. A person who reenters after their first deadline and converts on the second attempt can drop out of the Hogflare funnel. |
| First-time daily or Monday-start weekly retention with named start and return events and 2–31 total intervals | Counts subsequent returns in exact periods on the first observed start cohort. Day 0 requires a later return event. Only fully observed cells contribute to the weighted curve, and follow-up can extend past the selected start dates. A person who starts Monday and returns Tuesday contributes zero Monday returns and one Tuesday return. |

Recurring retention, unordered or exclusion funnels, action/group entities, HogQL, formulas, multi-series trends, unsupported properties, and unrecognized query settings receive individual reasons. For weekly retention, supply explicit source date bounds. Definitions with destination date or measurement constraints can be reviewed in [product funnels](product-funnels.md) and [retention](product-retention.md).

The source host, project, object type and numeric ID determine a stable destination UUID. Use the same canonical source host on each run. An interrupted import can be repeated. Existing definitions and edited dashboards are preserved, and differing content is reported as a conflict. Normally created insights remain newest-first, followed by imported definitions in stable ID order. The JSON report contains the disposition of each object. Exit status `0` means all objects succeeded, `2` means the report contains unsupported objects or conflicts, and `1` means an API, authentication or configuration failure interrupted the run. Review the reasons before cutover.

## Required Inputs

```bash
export POSTHOG_PROJECT_ID="<project_id>"
export POSTHOG_PERSONAL_API_KEY="phx_..."
export CLOUDFLARE_PIPELINE_ENDPOINT="https://<stream-id>.ingest.cloudflare.com"
export CLOUDFLARE_PIPELINE_AUTH_TOKEN="<pipeline token>" # if your stream requires it
```

## Optional Inputs

```bash
export POSTHOG_HOST="https://us.posthog.com" # or https://eu.posthog.com / self-hosted URL
export POSTHOG_ENVIRONMENT_ID="<environment_id>" # recommended for current PostHog persons/groups APIs
export HOGFLARE_API_KEY="phc_..."
export POSTHOG_TEAM_ID="1"
export POSTHOG_GROUP_TYPE_0="company"
export IMPORT_FROM="2025-01-01"
export IMPORT_TO="2025-02-01"
export IMPORT_BATCH_SIZE="500"
export IMPORT_PERSONS_OFFSET="0" # resume guardrails
export IMPORT_EVENTS_OFFSET="0"
export IMPORT_EVENTS_AFTER_TIMESTAMP="2024-09-21T03:24:11Z"
export IMPORT_EVENTS_AFTER_UUID="0192129b-c354-77b4-b496-9be7ec571fb4"
export IMPORT_EVENT_UUIDS_FILE="/tmp/missing-event-uuids.txt"
export IMPORT_EVENT_WINDOW_DAYS="7"
export IMPORT_EVENT_WINDOW_HOURS="6" # use days or hours, not both
export IMPORT_MAX_PERSONS="1000" # optional guardrails for smoke tests
export IMPORT_MAX_GROUPS="1000"
export IMPORT_MAX_EVENTS="1000"
export IMPORT_STATE_FILE=".hogflare-import-state.jsonl"
export IMPORT_TARGET_ACCOUNT_ID="<cloudflare_account_id>"
export IMPORT_TARGET_BUCKET="<r2_bucket>"
export IMPORT_TARGET_TABLE="default.hogflare_events_v3"
export IMPORT_PERSONS_TARGET_TABLE="default.hogflare_persons_v2"
export WRANGLER_R2_SQL_AUTH_TOKEN="<r2 sql token>"
export CLOUDFLARE_PERSONS_PIPELINE_ENDPOINT="https://<persons-stream-id>.ingest.cloudflare.com"
export CLOUDFLARE_PERSONS_PIPELINE_AUTH_TOKEN="<persons pipeline token>" # falls back to event pipeline token
export IMPORT_CLOUDFLARE_API_TOKEN="<token with Pipelines read>" # optional auto flush discovery
export IMPORT_PIPELINE_FLUSH_SECS="300" # fallback if Pipelines read is unavailable
```

Production imports require R2 SQL target checks by default. The importer uses stable import keys, queries the target before each batch, and skips rows that are already present. Cloudflare Pipeline/R2 is append-only and does not enforce uniqueness by itself. Passing `--no-target-check` or `IMPORT_TARGET_CHECKS=false` opts out and should only be used for local tests.

Retry behavior is intentionally conservative. Import sends are not blindly retried after a transport or response error because the pipeline may have accepted the batch even if the client did not receive the response. The importer aligns its wait window to the Cloudflare Pipeline sink rolling policy when `IMPORT_CLOUDFLARE_API_TOKEN` can read Pipelines. Without that API access, it uses `IMPORT_PIPELINE_FLUSH_SECS`, defaulting conservatively to 300 seconds. The wait is `max(60s, 2 * flush + 30s)`, unless `IMPORT_TARGET_WAIT_SECS` is set explicitly.

The local state file scopes each checkpoint to its source project, destination streams and tables, and destination project identity. An existing checkpoint from another project is ignored. Older unscoped checkpoints require target checks to reconcile. All target lookups use the destination API key, including retries and snapshot lookups. If the destination API key is omitted, target checks only consider rows with a null key; reserve this legacy mode for a dedicated warehouse.

## Dry Run

```bash
cargo run --bin import_posthog -- --dry-run
```

## Run Import

```bash
cargo run --bin import_posthog
```

You can also pass flags instead of env vars:

```bash
cargo run --bin import_posthog -- \
  --posthog-host https://us.posthog.com \
  --project-id 12345 \
  --environment-id 67890 \
  --personal-api-key "$POSTHOG_PERSONAL_API_KEY" \
  --pipeline-endpoint "$CLOUDFLARE_PIPELINE_ENDPOINT" \
  --pipeline-auth-token "$CLOUDFLARE_PIPELINE_AUTH_TOKEN" \
  --persons-pipeline-endpoint "$CLOUDFLARE_PERSONS_PIPELINE_ENDPOINT" \
  --persons-pipeline-auth-token "$CLOUDFLARE_PERSONS_PIPELINE_AUTH_TOKEN" \
  --hogflare-api-key phc_example \
  --from 2025-01-01 \
  --to 2025-02-01 \
  --persons-offset 0 \
  --events-offset 0 \
  --events-after-timestamp 2024-09-21T03:24:11Z \
  --events-after-uuid 0192129b-c354-77b4-b496-9be7ec571fb4 \
  --event-uuids-file /tmp/missing-event-uuids.txt \
  --event-window-hours 6 \
  --max-persons 1000 \
  --max-groups 1000 \
  --max-events 1000 \
  --import-state-file .hogflare-import-state.jsonl \
  --target-account-id "$CLOUDFLARE_ACCOUNT_ID" \
  --target-bucket hogflare \
  --target-table default.hogflare_events_v3 \
  --persons-target-table default.hogflare_persons_v2 \
  --target-auth-token "$WRANGLER_R2_SQL_AUTH_TOKEN" \
  --cloudflare-api-token "$CLOUDFLARE_API_TOKEN"
```

Use `--skip-persons`, `--skip-groups`, or `--skip-events` to import only part of the project. Use `--skip-person-output` when resuming an event import after person rows were already written; it still loads people for event hydration.
