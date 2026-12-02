# Product Analytics

Hogflare serves product analytics from `/analytics`. The Worker authenticates the reviewer, binds the project and sends chart queries to the native SQLCtx/DuckDB service over HTTPS. The query service independently enforces the project. The same charts run in the local native server. [Deployment and sign-in](deployment.md)

## API Config

Product analytics shares the same R2 Data Catalog warehouse credentials as replay, but uses analytics-specific names when provided:

| Setting | Notes |
| --- | --- |
| `POSTHOG_API_KEY` | Required project for the Worker and query service. |
| `HOGFLARE_QUERY_URL` / `HOGFLARE_QUERY_TOKEN` | Worker-to-service HTTPS origin and service secret. |
| `HOGFLARE_ANALYTICS_LOCAL_DATABASE` | For integration or development, attach an existing local DuckDB file instead of an Iceberg catalog. Default source tables are `events` and `persons`. |
| `HOGFLARE_ANALYTICS_PYTHON` | Optional pre-provisioned interpreter for the bridge. The container sets this to its build-time environment. |
| `HOGFLARE_ANALYTICS_ACCOUNT_ID` | Cloudflare account id for the R2 Data Catalog warehouse. Falls back to `HOGFLARE_REPLAY_ACCOUNT_ID`. |
| `HOGFLARE_ANALYTICS_BUCKET` | R2 bucket name backing the warehouse. Falls back to `HOGFLARE_REPLAY_BUCKET`. |
| `HOGFLARE_ANALYTICS_R2_SQL_TOKEN` | R2 SQL/Data Catalog token. Store as a secret. Falls back to `HOGFLARE_REPLAY_R2_SQL_TOKEN`. |
| `HOGFLARE_ANALYTICS_EVENTS_TABLE` | Iceberg events table. Falls back to `HOGFLARE_REPLAY_EVENTS_TABLE`. |
| `HOGFLARE_ANALYTICS_PERSONS_TABLE` | Optional Iceberg persons table. Defaults are inferred from the events table. |
| `HOGFLARE_ANALYTICS_MODEL_DIR` | Optional SQLCtx model directory. Defaults to `models`. |
| `HOGFLARE_ANALYTICS_SIDEMANTIC_SCRIPT` | Optional override for the native analytics worker script. |
| `HOGFLARE_ANALYTICS_PREAGG` | Optional SQLCtx pre-aggregation switch. Defaults to enabled. Set to `0` to disable. |
| `HOGFLARE_ANALYTICS_PREAGG_REFRESH` | Optional materialization switch. Defaults to enabled. Set to `0` to query the source models without building local rollups. |
| `HOGFLARE_ANALYTICS_PREAGG_SCHEMA` | Optional DuckDB schema for SQLCtx rollup tables. Defaults to `sidemantic_preagg`. |
| `HOGFLARE_ANALYTICS_PREAGG_DATABASE` | Optional local DuckDB path used to persist pre-aggregation partitions across worker restarts. Defaults to an account-and-bucket-specific file under `/tmp`. |
| `HOGFLARE_ANALYTICS_PREAGG_REFRESH_INTERVAL_SECONDS` | Optional bounded refresh cadence. Defaults to `3600` seconds. |
| `HOGFLARE_ANALYTICS_PREAGG_FULL_REFRESH_INTERVAL_SECONDS` | Optional full reconciliation cadence for historical backfills. Defaults to `86400` seconds. |

## Routes

- `/` serves the Hogflare app and opens product analytics by default.
- `/analytics` serves the product analytics view.
- `/analytics/api/charts` returns overview metrics, a focused trend, and semantic breakdowns including domains, referrers, browser, country, region, and city leaderboards.
- `/analytics/api/readiness` checks a real chart query, visible warehouse events and recordings, and supplies configuration guidance for each unavailable component. It requires reviewer access.
- `/replay` serves the replay feature.

At worker startup, SQLCtx bootstraps the complete history for known count-based chart shapes. It then refreshes recent day or month partitions on the configured cadence and, by default, performs a persisted full reconciliation daily so historical backfills and offline events cannot remain stale indefinitely. The local DuckDB file preserves partitions and the reconciliation watermark across worker restarts. `metric`, `dimension`, and `granularity` choose the focused chart. `semantic_filters` carries clickable cross-filter state as a JSON object of semantic dimensions to values. Analytics leaderboards show up to ten named rows and group additional additive counts under Others.

## Query semantics

Charts use UTC. `date_from` includes its instant and `date_to` excludes it. A bounded day, week, month or hour series includes empty buckets. Weeks start on Monday. With `compare_previous=true`, each summary and selected series point includes `previous_value` for the immediately preceding interval of equal elapsed length. Prior events shift forward by that interval before bucketing, so a partial first or last bucket has a matching comparison.

| Question | Chart parameters | Population |
| --- | --- | --- |
| How many checkouts started? | `event_name=checkout_started`, `metric=events.capture_events` | Product event rows after UUID deduplication. |
| How many people started? | `event_name=checkout_started`, `metric=events.unique_users` | Linked anonymous and identified IDs count as one person. Unlinked visitors count by distinct ID. |
| How did paid checkouts vary by country? | Add `property_key=plan`, `property_value=paid`, `breakdown_property=country` | Event or pageview metric grouped by a top-level JSON property. Property names may contain punctuation. Equality compares the property's scalar text. Missing properties stay outside the ranking. |
| How long were sessions containing those checkouts? | `metric=sessions.average_session_seconds` with the event and property filters | SDK sessions starting in the window with at least one matching event in the window. Duration uses the complete session. |

Select a bucket or breakdown row to inspect contributors. The API uses the same chart parameters plus `panel=contributors`. The result contains events for counts, one representative event per person for unique users, or one row per qualifying SDK session for session metrics. Supply `breakdown_value` along with `breakdown_property` to inspect one property group while retaining a separate property filter. `limit` defaults to 50 and accepts 1–500; `has_more` flags additional matching rows. Named definitions can be saved and reopened as [saved insights](saved-insights.md).

The project filter applies to both source tables before identity resolution, sessionization and aggregation. Retried events with a project-scoped UUID retain the earliest ingested row. Historical events without UUIDs remain separate. Retention starts on the first product event and counts returns by the linked person. D1, D7 and D30 rates include only cohorts whose corresponding UTC day has ended. A web bounce is a session with exactly one pageview, zero autocaptures and a duration below ten seconds.

The pre-aggregation filename incorporates a digest of the configured project and warehouse. For maintenance, run `uv run --no-project python scripts/product_analytics_sidemantic.py --cache-path` with the service environment to print the exact path. Property filters, session membership filters and shifted prior-period queries read the scoped warehouse models directly.

## Release markers

In the analytics trend, choose **Mark deployment** and enter a release name and local deployment time. Flag publications and rollbacks appear automatically from the project's immutable flag revisions, including changed keys. Select a chart marker or expand **Release markers** for individual timestamps when several changes share a chart bucket. The chart shows the latest 100 changes in the selected range. Narrow the range for older changes.

The impact panel compares all project sessions during equal windows before and after the marker. Choose a window of 1–168 hours and enter the exact conversion event. A filtered event chart preselects its event. Each denominator counts distinct explicit session IDs with a capture event in that half-open UTC window. Each numerator counts sessions with at least one matching conversion. A session active on both sides qualifies once on each side. For a recent release, the panel shortens both windows to the time elapsed since release. Ingestion lag can change recent results.

For a flag, the first observed `$feature_flag_called` response in each window assigns a person and a session independently to a variant. People use linked identity where available, including sessionless SDK calls. The session conversion numerator requires the conversion at or after that session's first call. Boolean false is a measured response. Sessions without a matching response contribute only to the project-wide comparison. The panel links up to 20 sessions active after the change and 20 issues whose first recorded occurrence falls in the after window. These are observational comparisons.

CI can create a marker on the admin hostname using a publisher service token. Supply a stable UUID for retries. Reusing the ID with a changed label or explicit timestamp returns HTTP 409. Omitting `at` uses the server clock.

```sh
curl --fail-with-body \
  -H "CF-Access-Client-Id: $CF_ACCESS_CLIENT_ID" \
  -H "CF-Access-Client-Secret: $CF_ACCESS_CLIENT_SECRET" \
  --json '{"id":"6a48d798-a7bd-43b4-92e3-e423597bdba5","label":"Checkout 2.1","at":"2026-11-28T18:35:00Z"}' \
  "$HOGFLARE_ADMIN_ORIGIN/analytics/api/releases"
```

Use `GET /analytics/api/releases?date_from=<RFC3339>&date_to=<RFC3339>` to list markers and `GET /analytics/api/releases/<id>/impact?conversion_event=signup&flag=checkout&hours=24` for impact. Persist the query service's `HOGFLARE_RELEASES_DATABASE` SQLite file on durable storage. The supplied image uses `/data/releases.sqlite3` in the Compose query-data volume. Native development defaults to `.hogflare/releases.sqlite3`.
