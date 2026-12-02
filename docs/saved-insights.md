# Saved insights

Save an analytics query with a name, then share its `/analytics?insight=<id>` link with another reviewer of the same project. The link reopens the query definition and its filters against current warehouse data. The saved definition is immutable. Saving a changed query creates a new link.

The Worker stores insights in the `INSIGHTS` Durable Object binding, with one object per project. The native server stores them under `.wrangler/state/insights` in its working directory. Set `HOGFLARE_INSIGHTS_DIR` to a persistent local volume when running the native application. The query subprocess does not need that volume. The application obtains the project from its reviewer configuration.

Choose **Funnels** from the insight type selector in Product analytics to analyze ordered events across sessions. Save the analysis to reuse it as a dashboard tile or enable its scoped results endpoint. A funnel definition uses `query.kind = "funnel"` and `query.definition` contains its JSON-encoded steps and settings. The callable response includes the aggregate under `result`, the effective date range under `period`, and its warehouse freshness. Contributor details require reviewer access.

Choose **Retention** in Product analytics to compare first-observed start cohorts and subsequent returns. Saved retention analyses support dashboard tiles and scoped result tokens. [Retention definitions and maturity](product-retention.md).

## Dashboards

Open **Dashboards** in the reviewer sidebar. Choose **New dashboard**, give it a name and add saved insights in the order you want them to appear. **Edit dashboard** lets you rename the dashboard, move tiles, or remove them. Each dashboard belongs to the current project and holds up to 32 distinct insights.

New dashboards appear first in creation order. Dashboards saved before creation-ordered IDs appear after them in their previous order. Opening a tile in analytics shows any saved person, session, or result-limit constraint as a filter you can remove from the current analysis.

Tiles initially cover the past seven UTC calendar days, including today. Apply a date range once to refresh all tiles, then copy the dashboard URL to share that range with another reviewer. Each tile uses the saved measure and filters. Its title opens the full analysis for the displayed range. **Explore contributors** opens the matching people and sessions, and selecting a property breakdown narrows that list to the selected value. Session links include the contributing event's timestamp.

The reviewer API accepts `POST /analytics/api/dashboards` with a `name` and an ordered `tiles` array of saved insight IDs. The response includes the dashboard ID and revision. Read it with `GET /analytics/api/dashboards/:id`. To edit, send the full name and tile list with the current `revision` to `PUT /analytics/api/dashboards/:id`. A concurrent change returns HTTP 409. `GET /analytics/api/dashboards` lists dashboards with the same cursor and limit conventions as saved insights. The native server keeps dashboards on the insights volume. Workers use SQLite in the project's existing insight Durable Object.

## API

| Method | Path | Result |
| --- | --- | --- |
| POST | `/analytics/api/insights` | Save a definition and return HTTP 201 with its ID, name, query, creation time, and relative link. |
| GET | `/analytics/api/insights` | List insights newest first. Use `limit` (1–100, default 50) and pass the returned `next_cursor` as `cursor` for the next page. |
| GET | `/analytics/api/insights/:id` | Open the saved definition. Returns HTTP 404 when no insight with that ID belongs to the current project. |

Send the same string-valued settings used by the analytics URL. For example:

```json
{
  "name": "Pro checkout users",
  "query": {
    "event_name": "Checkout Started",
    "metric": "events.unique_users",
    "property_key": "plan",
    "property_value": "pro",
    "breakdown_property": "country",
    "compare_previous": "true"
  }
}
```

## Call a saved insight

Open **Saved insights**, choose **API access** beside the insight, then **Create token** and **Copy request**. The request uses a bearer token for that insight on this deployment. The token appears once. **Revoke token** disables subsequent calls. Each insight supports one active token.

The result endpoint accepts a GET with optional `date_from` and `date_to` parameters. Each override replaces the corresponding saved bound. Use a UTC date or an RFC 3339 timestamp with a timezone. The start is inclusive and the end is exclusive. Relative presets resolve at request time in UTC. A date range can span up to 100,000 buckets at the saved granularity.

```sh
curl --fail --header "Authorization: Bearer $INSIGHT_TOKEN" \
  "https://hogflare.example/api/insights/$INSIGHT_ID/results?date_from=2026-05-01&date_to=2026-06-01"
```

The response includes the effective `period`, the selected metric and grain in `focus`, chronological `rows` with `bucket` and `value`, and any saved breakdown. A period comparison adds `previous_value` to each row. Empty periods can contain zero-valued rows. `freshness.queried_at` records when the request completed. `freshness.latest_matching_at` reports the latest timestamp of a row that contributes to the selected metric after the saved filters and date range are applied. It is null when no row contributes. For example, a period containing only replay snapshots has null freshness for the capture-events metric. Late arrivals and the configured preaggregation refresh interval can still affect a bucket.

| Reviewer method | Path | Result |
| --- | --- | --- |
| GET | `/analytics/api/insights/:id/access` | Read the enabled status. |
| POST | `/analytics/api/insights/:id/access` | Issue or rotate the token and return the token and endpoint. |
| DELETE | `/analytics/api/insights/:id/access` | Revoke access and return the disabled status. |

Token management uses the deployment’s configured reviewer project and the same authentication as the saved insight. Both storage backends persist only a SHA-256 digest of the random 256-bit secret. A caller with an absent, incorrect, replaced, or revoked token receives HTTP 401. Unsupported query parameters and invalid date ranges return HTTP 400.

## Insight alerts

Open **Alerts** on a saved insight. Give the rule a name, select a completed UTC hour or day, and choose a fixed threshold (**Above** or **Below**) or a percentage increase or decrease from the preceding period. **Test condition** evaluates your draft and displays the window and values without saving the rule or sending a notification. **Send notifications** enables scheduled evaluation. Deselect it to pause future evaluations. Deleting a rule removes its queued notifications. An in-flight notification may already have reached its destination.

Trend rules use a scalar for the full period with the saved metric and filters. They ignore chart breakdowns, chart date bounds, and chart granularity. Funnel rules measure the percent of entrants who completed the saved steps, with a value from 0 to 100. The latest eligible entrant period must end at least one full conversion window plus the warehouse settling time before evaluation. For example, a daily funnel with a 25-hour conversion window and a 10-minute settling delay first evaluates Monday's entrants after 01:10 UTC on Wednesday.

A percentage change is relative to the previous period's value. A fall from 80% to 60% funnel conversion is a 25% decrease. A comparison needs a positive previous value. A funnel with zero entrants and an average with no observations have no comparable value. An empty count is a valid zero when the warehouse has visible project ingestion through the evaluated period, including the conversion deadline for a funnel, and the ingestion timestamp is within the configured freshness interval. When `POSTHOG_TEAM_ID` is configured, the freshness query also checks that team. Stale data and failed queries appear separately in the alert status. Both preserve the last confirmed breach state and produce no transition. The next tick rechecks an unavailable evaluation, and after downtime the schedule uses the latest eligible period.

| Reviewer method | Path | Result |
| --- | --- | --- |
| GET | `/analytics/api/insights/:id/alerts` | List rules, latest observations, and delivery state. |
| POST | `/analytics/api/insights/:id/alerts` | Create a rule. |
| POST | `/analytics/api/insights/:id/alerts/test` | Evaluate a draft rule. |
| PUT | `/analytics/api/insights/:id/alerts/:alert_id` | Replace a rule, passing `revision` and `spec`. |
| DELETE | `/analytics/api/insights/:id/alerts/:alert_id` | Delete a rule, passing `revision`. |

Creation and preview take the rule fields directly, for example `{"name":"Checkout drop","period":"day","operator":"decrease_percent","threshold":30,"enabled":true}`. The available operators are `above`, `below`, `increase_percent`, and `decrease_percent`. A fixed threshold is strict and a percentage change qualifies at the threshold. There can be up to ten alerts per insight and fifty per project. A stale revision returns HTTP 409. Rule changes to the period, operator, or threshold start a new breach history. Pending notifications from the previous configuration still deliver unless the rule is deleted.

### Delivery

Set `HOGFLARE_ALERT_WEBHOOK_URL` to the deployment's HTTPS receiver URL, `HOGFLARE_ALERT_WEBHOOK_SECRET` to a random secret of at least 32 bytes, and `HOGFLARE_ALERT_PUBLIC_URL` to the Hogflare reviewer origin. For Worker deployments, store the signing secret as a Worker secret and add the five-minute cron trigger in [the Wrangler example](../wrangler.toml.example). The native Hogflare server polls at the same interval and evaluates on startup. Workers persist state in the insight Durable Object. The native server keeps it on `HOGFLARE_INSIGHTS_DIR`. Optional `HOGFLARE_ALERT_SOURCE_MAX_AGE_MINUTES` defaults to `60`, and `HOGFLARE_ALERT_SETTLE_MINUTES` defaults to `10`. Plain HTTP is accepted for loopback development endpoints.

The receiver gets an HTTP POST with the alert name and revision, exact insight link and date bounds, condition, window and measured values. An initial breach and a confirmed return to clear each queue one transition. Verify `X-Hogflare-Signature` (`v1=` followed by the hexadecimal HMAC-SHA256 of the raw request body with the configured secret). Acknowledge with HTTP 2xx only after processing. The stable `Idempotency-Key` header matches the JSON `event_id`, so receivers can deduplicate retries after timeouts or a restart. Retries preserve order within a rule, back off up to an hour, and do not follow redirects. If a receiver is unavailable long enough to leave 16 events pending for one rule, evaluation of that rule pauses until a delivery succeeds.
