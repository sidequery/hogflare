# Deployment

## Quick Start

The supported deployment has one project per Worker. The Worker owns SDK ingestion, Durable Objects, replay reads and the authenticated reviewer UI. A native query service runs SQLCtx and DuckDB over the same Iceberg warehouse for analytics and issue investigation. Both use the same `POSTHOG_API_KEY`. The query service exposes no SDK capture endpoints. Cloudflare now calls Pipelines, R2 Data Catalog and R2 SQL **Basin Pipelines, Basin Catalog and Basin SQL**. Existing resources continue to work. [Cloudflare Basin](https://developers.cloudflare.com/basin/)

1. Create R2 Data Catalog-backed Pipelines resources.
2. Copy `wrangler.toml.example` to `wrangler.toml` and set the stream endpoints.
3. Deploy the native query service and configure reviewer access as described below.
4. Set Wrangler secrets, then build and deploy the Worker.
5. Send a capture/identify verification flow and check warehouse, chart and replay readiness.

### Deploy the query service

Set `POSTHOG_API_KEY`, `HOGFLARE_QUERY_TOKEN`, `HOGFLARE_ANALYTICS_ACCOUNT_ID`, `HOGFLARE_ANALYTICS_BUCKET` and `HOGFLARE_ANALYTICS_R2_SQL_TOKEN` in the service host's environment. Use a separate random query-service token and warehouse credential. Optional `HOGFLARE_ANALYTICS_EVENTS_TABLE` and `HOGFLARE_ANALYTICS_PERSONS_TABLE` select the same tables as the Worker. The default names are `default.hogflare_events` and `default.hogflare_persons`.

```bash
docker compose --profile analytics up --build -d query-service
curl -fsS http://127.0.0.1:4871/healthz
```

Put the service behind an HTTPS reverse proxy or a Cloudflare Tunnel and configure `HOGFLARE_QUERY_URL` on the Worker to that origin, for example `https://query.example.com`. Use end-to-end TLS outside loopback. The service admits only authenticated queries at `POST /internal/query` and independently enforces its configured project. Set its matching `HOGFLARE_QUERY_TOKEN` as a Worker secret. Query clients and warehouse credentials stay server-side. The Compose port is bound to loopback and the named volume stores rollups and uploaded source maps. Run one writer per volume.

The native service can also be built with `cargo build --release --bin query_service`. Deploy the binary alongside `scripts/` and `models/`, set `HOGFLARE_APP_DIR` to that directory, and supply either `uv` or an interpreter with the script's pinned dependencies via `HOGFLARE_ANALYTICS_PYTHON`. Set `HOGFLARE_QUERY_ADDR` to override the default `127.0.0.1:4871`.

### Reviewer sign-in and project scope

Provision the application and its identity policies with the [Cloudflare Access Terraform module](../deploy/admin-access/README.md).

Configure `POSTHOG_API_KEY` for the single project this deployment serves. Put the entire admin hostname behind a Cloudflare Access self-hosted application. Configure an Access Allow policy for the people or groups that may see project data, using your organization's chosen identity providers. Keep the SDK hostname available to instrumented clients.

On the Worker or native origin, set `HOGFLARE_ACCESS_TEAM_DOMAIN` to your bare team hostname (for example `example.cloudflareaccess.com`) and `HOGFLARE_ACCESS_AUD` to this application's audience tag. Every admin page, asset and admin API verifies the signed Access application assertion. Access configuration takes precedence over Basic and local login on every hostname. Incomplete settings fail at startup or Worker request initialization. The public capture token grants no admin permissions.

Admitted users have the viewer role. Set `HOGFLARE_ACCESS_PUBLISHERS` to comma-separated exact email addresses to grant publishing, including saving insights, dashboards and cohorts, changing issue status, and publishing flags. For automation, create a Service Auth policy on the admin application, send the service token's client ID and secret to the admin hostname, and add its exact client ID to `HOGFLARE_ACCESS_PUBLISHER_SERVICE_TOKENS` for writes. Import and other operator APIs also enforce their existing credentials. `GET /admin/api/session` reports the effective role. [Access application claims](https://developers.cloudflare.com/cloudflare-one/access-controls/applications/http-apps/authorization-cookie/application-token/)

For existing deployments using HTTP Basic, set the Worker secret `HOGFLARE_REVIEWER_PASSWORD` and use the username `reviewer`. Local development can use `HOGFLARE_ALLOW_LOCAL_REVIEW=1` with `POSTHOG_API_KEY` on a native server bound to loopback. Both modes grant publisher permissions. Without configured admin authentication, reviewer routes remain disabled. Native development ingestion resets its in-memory identities on restart.

The examples below use stable table names for a fresh deployment: `default.hogflare_events` and `default.hogflare_persons`. If you use versioned names during migration, substitute those names consistently in the sink commands and queries.

## Create Pipeline Resources

Set these values before creating sinks:

```bash
export R2_BUCKET="<bucket-name>"
export R2_CATALOG_TOKEN="<r2-data-catalog-token>"
```

`R2_CATALOG_TOKEN` is the token used by R2 Data Catalog/R2 SQL clients such as DuckDB or PyIceberg. The bucket must have R2 Data Catalog enabled before creating `r2-data-catalog` sinks.

Create the events stream, sink, and pipeline:

```bash
bunx wrangler pipelines streams create hogflare_events_stream \
  --schema-file scripts/events-pipeline-schema.json \
  --http-enabled true \
  --http-auth true

bunx wrangler pipelines sinks create hogflare_events_sink \
  --type r2-data-catalog \
  --bucket "$R2_BUCKET" \
  --namespace default \
  --table hogflare_events \
  --catalog-token "$R2_CATALOG_TOKEN" \
  --roll-interval 60

bunx wrangler pipelines create hogflare_events_pipeline \
  --sql "INSERT INTO hogflare_events_sink SELECT * FROM hogflare_events_stream;"
```

Create the persons stream, sink, and pipeline if you want queryable people in Iceberg:

```bash
bunx wrangler pipelines streams create hogflare_persons_stream \
  --schema-file scripts/persons-pipeline-schema.json \
  --http-enabled true \
  --http-auth true

bunx wrangler pipelines sinks create hogflare_persons_sink \
  --type r2-data-catalog \
  --bucket "$R2_BUCKET" \
  --namespace default \
  --table hogflare_persons \
  --catalog-token "$R2_CATALOG_TOKEN" \
  --roll-interval 60

bunx wrangler pipelines create hogflare_persons_pipeline \
  --sql "INSERT INTO hogflare_persons_sink SELECT * FROM hogflare_persons_stream;"
```

Each stream creation command prints an HTTP endpoint like `https://<stream-id>.ingest.cloudflare.com`. Use those endpoints in `wrangler.toml`.

## Wrangler Config

Copy the example and fill in the stream endpoints:

```bash
cp wrangler.toml.example wrangler.toml
```

Keep the Durable Object bindings and all migrations from [the example](../wrangler.toml.example), including the saved insights and flag configuration stores. When upgrading an existing Worker, append the new bindings and migration to the existing configuration.

To enable [saved insight alerts](saved-insights.md#insight-alerts), include the example five-minute Cron Trigger and configure the webhook destination, signing secret, and public reviewer origin on the Worker. Deploy the updated query service before enabling rules. On native deployments, configure the same settings and put `HOGFLARE_INSIGHTS_DIR` on a persistent local volume.

## Configuration Reference

| Setting | Required | Notes |
| --- | --- | --- |
| `CLOUDFLARE_PIPELINE_ENDPOINT` | Yes | Events stream HTTP endpoint from `wrangler pipelines streams create`. |
| `CLOUDFLARE_PIPELINE_AUTH_TOKEN` | Yes, for authenticated streams | Bearer token used for events stream HTTP ingest. |
| `CLOUDFLARE_PERSONS_PIPELINE_ENDPOINT` | No | Persons stream endpoint. Set this to write person snapshots to Iceberg. |
| `CLOUDFLARE_PERSONS_PIPELINE_AUTH_TOKEN` | No | Falls back to `CLOUDFLARE_PIPELINE_AUTH_TOKEN` when omitted. |
| `CLOUDFLARE_PIPELINE_TIMEOUT_SECS` | No | Defaults to 10 seconds. |
| `POSTHOG_API_KEY` | For the reviewer UI and query service | Project token for this deployment. |
| `POSTHOG_TEAM_ID` | No | Optional team id attached to event and person rows. |
| `POSTHOG_GROUP_TYPE_0..4` | No | Maps PostHog group types to `group0..group4`; set `POSTHOG_GROUP_TYPE_0=company` to populate `group0` for company groups. |
| `POSTHOG_SESSION_RECORDING_ENDPOINT` | No | Returned in `/decide` session recording config. |
| `HOGFLARE_REPLAY_ACCOUNT_ID` | No | Enables the `/replay` UI API when set with bucket and token. |
| `HOGFLARE_REPLAY_BUCKET` | No | R2 bucket name backing the R2 Data Catalog warehouse. |
| `HOGFLARE_REPLAY_R2_SQL_TOKEN` | No | R2 SQL/Data Catalog token used server-side to query replay rows. Store as a secret. |
| `HOGFLARE_REPLAY_EVENTS_TABLE` | No | Iceberg events table queried by replay APIs. Defaults to `default.hogflare_events`. |
| `HOGFLARE_REPLAY_QUERY_LIMIT` | No | Maximum rows per warehouse query page. Exact recording lookups can read multiple pages. Defaults to `5000`. |
| `POSTHOG_SIGNING_SECRET` | No | Enables HMAC request signature checks. |
| `PERSON_DEBUG_TOKEN` | No | Enables authenticated administrative endpoints: `/__debug/person/:id` and error issue status updates. |
| `HOGFLARE_FEATURE_FLAGS` | No | JSON flag config used by `/decide` and `/flags`. |
| `HOGFLARE_LOCAL_FLAG_SECRET` | For server SDK local evaluation | Separate random credential for the authenticated flag definitions endpoints. See [server SDK local evaluation](feature-flags.md#server-sdk-local-evaluation). |
| `HOGFLARE_QUERY_URL` | For Worker analytics and issues | HTTPS origin of the native query service. |
| `HOGFLARE_QUERY_TOKEN` | For the query tier | Shared service credential. Configure at both ends. |
| `HOGFLARE_ACCESS_TEAM_DOMAIN`, `HOGFLARE_ACCESS_AUD` | For Cloudflare Access | Team hostname and the admin application's audience tag. |
| `HOGFLARE_ACCESS_PUBLISHERS`, `HOGFLARE_ACCESS_PUBLISHER_SERVICE_TOKENS` | Optional | Comma-separated publisher emails and service-token client IDs, respectively. |
| `HOGFLARE_REVIEWER_PASSWORD` | Legacy Basic auth | Shared reviewer password, effective only outside Access mode. |

## Secrets

Use a Cloudflare API token that can write to Pipelines for `CLOUDFLARE_PIPELINE_AUTH_TOKEN`. The same token can usually be reused for the persons stream.

```bash
bunx wrangler secret put CLOUDFLARE_PIPELINE_AUTH_TOKEN
# Optional. If omitted, the persons pipeline uses CLOUDFLARE_PIPELINE_AUTH_TOKEN.
bunx wrangler secret put CLOUDFLARE_PERSONS_PIPELINE_AUTH_TOKEN

# Optional.
bunx wrangler secret put POSTHOG_SIGNING_SECRET
bunx wrangler secret put PERSON_DEBUG_TOKEN
bunx wrangler secret put HOGFLARE_FEATURE_FLAGS
bunx wrangler secret put HOGFLARE_LOCAL_FLAG_SECRET
bunx wrangler secret put HOGFLARE_REPLAY_R2_SQL_TOKEN
bunx wrangler secret put HOGFLARE_QUERY_TOKEN
# Legacy Basic-auth mode only
# bunx wrangler secret put HOGFLARE_REVIEWER_PASSWORD
```

## Deploy

```bash
worker-build --release
bunx wrangler deploy
```

## Verify Deployment

```bash
export HOGFLARE_URL="https://<your-worker>.workers.dev"
export HOGFLARE_API_KEY="$POSTHOG_API_KEY"
export HOGFLARE_ANON_ID="verify_anon_$(date -u +%Y%m%d%H%M%S)"
export HOGFLARE_USER_ID="verify_user_$(date -u +%Y%m%d%H%M%S)"
```

Send an anonymous capture:

```bash
curl -X POST "$HOGFLARE_URL/capture" \
  -H "Content-Type: application/json" \
  -d "{
    \"api_key\": \"$HOGFLARE_API_KEY\",
    \"event\": \"verify-anon-capture\",
    \"distinct_id\": \"$HOGFLARE_ANON_ID\",
    \"properties\": {
      \"\$set\": { \"initial_referrer\": \"docs\" },
      \"\$set_once\": { \"first_seen_source\": \"readme\" }
    }
  }"
```

Identify the user and link the anonymous ID:

```bash
curl -X POST "$HOGFLARE_URL/identify" \
  -H "Content-Type: application/json" \
  -d "{
    \"api_key\": \"$HOGFLARE_API_KEY\",
    \"distinct_id\": \"$HOGFLARE_USER_ID\",
    \"properties\": {
      \"\$anon_distinct_id\": \"$HOGFLARE_ANON_ID\",
      \"\$set\": { \"email\": \"verify@example.com\", \"plan\": \"pro\" },
      \"\$set_once\": { \"signup_source\": \"readme\" }
    }
  }"
```

Send a post-identify capture:

```bash
curl -X POST "$HOGFLARE_URL/capture" \
  -H "Content-Type: application/json" \
  -d "{
    \"api_key\": \"$HOGFLARE_API_KEY\",
    \"event\": \"verify-identified-capture\",
    \"distinct_id\": \"$HOGFLARE_USER_ID\",
    \"properties\": { \"button\": \"verify\" }
  }"
```

Wait for the sink roll interval, then query R2 SQL:

```bash
export R2_WAREHOUSE="<account-id>_<bucket-name>"
export WRANGLER_R2_SQL_AUTH_TOKEN="$R2_CATALOG_TOKEN"

bunx wrangler r2 sql query "$R2_WAREHOUSE" \
  "select event, distinct_id, person_id, person_properties
   from default.hogflare_events
   where api_key = '$HOGFLARE_API_KEY'
   order by created_at asc"

bunx wrangler r2 sql query "$R2_WAREHOUSE" \
  "select operation, canonical_distinct_id, person_id, distinct_ids, merged_properties
   from default.hogflare_persons
   where api_key = '$HOGFLARE_API_KEY'
   order by updated_at asc"
```

Expected result: the three event rows share one `person_id`, and the persons table has `capture`, `identify`, `capture` snapshots. After identify, `distinct_ids` should include both the anonymous and identified IDs.

`GET /healthz` reports process liveness. Sign in and open **Filters → Connection status**, or request `GET /analytics/api/readiness`, to check the project warehouse, analytics and replay. The checks actually read the warehouse and request a trend from the query tier. An empty warehouse and an unavailable one have separate statuses. To confirm fresh delivery, send a uniquely named event and wait for it in the Events explorer after the configured sink roll interval. The latest warehouse event time identifies the last visible row and may represent an older import.

The [deployment qualification guide](qualification.md) runs the SDK-to-chart and replay checks against a deployment URL and provides a separate workload benchmark.

## Local Development

The repo includes a lightweight fake pipeline used by tests.

```bash
docker compose up --build -d fake-pipeline
```

```bash
# .env.local (not committed)
CLOUDFLARE_PIPELINE_ENDPOINT=http://127.0.0.1:8088/
CLOUDFLARE_PERSONS_PIPELINE_ENDPOINT=http://127.0.0.1:8088/
CLOUDFLARE_PIPELINE_TIMEOUT_SECS=5
```

```bash
cargo run --bin hogflare
```

## Cleanup

Delete Pipelines resources in dependency order: pipelines first, then streams and sinks.

```bash
bunx wrangler pipelines list
bunx wrangler pipelines delete <pipeline-id> --force

bunx wrangler pipelines streams list
bunx wrangler pipelines streams delete <stream-id> --force

bunx wrangler pipelines sinks list
bunx wrangler pipelines sinks delete <sink-id> --force
```

`wrangler r2 sql query` is read-only. To drop an Iceberg table from R2 Data Catalog, use the Iceberg catalog API. One local option is PyIceberg:

```bash
R2_CATALOG_TOKEN="<r2-data-catalog-token>" uv run --with pyiceberg python - <<'PY'
import os
from pyiceberg.catalog.rest import RestCatalog

catalog = RestCatalog(
    name="hogflare",
    warehouse="<account-id>_<bucket-name>",
    uri="https://catalog.cloudflarestorage.com/<account-id>/<bucket-name>",
    token=os.environ["R2_CATALOG_TOKEN"],
)

catalog.drop_table(("default", "<table-name>"), purge_requested=True)
PY
```
