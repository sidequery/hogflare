# Project retention and person erasure

Use `scripts/data_lifecycle.py` on the native query tier's cache volume. A retention job expires project events and recordings by ingestion time (`created_at`) and person snapshots by `updated_at`. It retains the live identity needed for future identify and flag requests. An erasure job takes the exact stored person ID, including an imported non-UUID key, and removes that person's history, recordings, and live records and redirects. Both operations invalidate the project's derived analytics cache. Saved insight definitions re-query the warehouse when opened.

## Configure the operator

Use the same `POSTHOG_API_KEY`, analytics warehouse/table settings, and cache volume as the deployed query service. Configure a named PyIceberg REST catalog with the Basin catalog URI, warehouse, and token with write access to both R2 and the catalog. PyIceberg supports a project-local configuration or environment variables such as `PYICEBERG_CATALOG__HOGFLARE__URI`, `PYICEBERG_CATALOG__HOGFLARE__WAREHOUSE`, and `PYICEBERG_CATALOG__HOGFLARE__TOKEN`. For live erasure set a separate `HOGFLARE_LIFECYCLE_TOKEN` Worker secret and supply it in the operator environment. Point `--worker` at the admin hostname with its durable persons binding. Set `CF_ACCESS_CLIENT_ID` and `CF_ACCESS_CLIENT_SECRET` for a publisher service token, or `HOGFLARE_REVIEWER_PASSWORD` on a legacy Basic-auth deployment. [Cloudflare PyIceberg configuration](https://developers.cloudflare.com/basin-catalog/config-examples/pyiceberg/)

Keep each job's journal in a private operator directory. Journals contain identity aliases, object paths, table UUIDs and progress, and are written with owner-only permissions. Save the journal and lock file on a persistent filesystem with POSIX locks and atomic rename. All retries use the same journal. Keep a redacted receipt of the result and expire the working journal under the operator's data retention policy.

## Plan and apply

Run either command with a new journal. Planning counts matches, verifies the table identity and cache location, and records matching data files from the snapshots the catalog still exposes. It leaves source tables, the live identity and the cache intact. The file scan can be substantial for a warehouse with a long time-travel history.

```sh
uv run scripts/data_lifecycle.py plan --journal "$JOB" --project "$POSTHOG_API_KEY" \
  --catalog hogflare retention --days 90
```

```sh
uv run scripts/data_lifecycle.py plan --journal "$JOB" --project "$POSTHOG_API_KEY" \
  --catalog hogflare erase --worker "$WORKER_ORIGIN" --person-id "$PERSON_ID"
```

For a live person with no warehouse snapshot yet, also supply `--distinct-id`. Identity must be proven by the warehouse or the live canonical record. A shared or reassigned alias with another recorded owner requires operator reconciliation. Use `--events` and `--persons` before the mode to override the default event and person table names. Retention jobs freeze the UTC cutoff at planning time. A scheduler can invoke this command with a new journal for each recurrence.

Pause new ingestion and imports, drain previously accepted writes from Cloudflare Pipelines through the sink's rolling interval, and stop query processes using the target cache. This establishes a maintenance window across independently committed systems. Existing read replicas or pre-migration rollups on other volumes need separate invalidation. Include extra known cache paths in the plan with repeatable `--check-cache-file` options. These files are only checked for removal by their operator. Confirm the plan against your project and pass its returned job UUID.

```sh
uv run scripts/data_lifecycle.py apply --journal "$JOB" --confirm-job "$JOB_ID"
uv run scripts/data_lifecycle.py verify --journal "$JOB"
uv run scripts/data_lifecycle.py receipt --journal "$JOB"
```

A person job deletes scoped Iceberg rows transactionally, erases aliases before the live canonical record, and clears the project cache. The Worker checks the current owner and uses a Durable Object transaction for the final compare-and-delete. New aliases observed after planning require a new plan. After an interruption, inspect the journal and run `apply` again with the same job ID. Recheck after the sink drains. Ingestion and reader processes may resume after logical deletion and cache invalidation. A later capture can create fresh data for that user. Handle suppression of future capture at the source.

## Interpret verification

- `logical_pending` means matched rows, live objects, old caches, or candidate legacy rows with missing project attribution remain. Unattributed rows are counted separately for reconciliation.
- `files_pending` means current logical data and cache are clear, but at least one tracked Iceberg data object still exists. Exit code 2 reports either pending state.
- `verified` means the current scoped row checks, live-store checks for erasure, declared cache checks and physical absence checks for tracked catalog data files all passed. It describes the storages and snapshot history visible to this job. Retained manifest statistics, backups, previously orphaned or exported files, operator-authored notes and identifiers embedded in saved definitions or arbitrary payloads require their own inventory. Durable Object backup retention follows the provider's own lifecycle.

Basin snapshot expiration and cleanup govern when previous Parquet files disappear. Configure table maintenance to match the project policy and rerun `verify`. Manually removing Parquet files outside the catalog can corrupt unrelated data. The operator CLI only commits filtered catalog deletes and checks old objects for existence. [Cloudflare catalog deletion and maintenance](https://developers.cloudflare.com/basin-catalog/deleting-data/)
