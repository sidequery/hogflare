# Session Replay

![Hogflare replay explorer](assets/replay-explorer.jpg)

Hogflare stores replay uploads in the same events table as product events, then serves a read-only replay explorer from `/replay`. The replay feature is for browsing recent sessions, searching events, inspecting funnel drop-offs, reviewing computed friction signals, and following a person journey.

## Ingestion

- SDK config advertises `sessionRecording: false` when `POSTHOG_SESSION_RECORDING_ENDPOINT` is unset.
- Set `POSTHOG_SESSION_RECORDING_ENDPOINT=/s/` to route replay uploads through Hogflare.
- `/s` accepts PostHog replay payloads, including gzip/gzip-js compressed browser SDK requests.
- Modern `$snapshot` payloads are normalized to `$snapshot_items` rows before they are sent through Cloudflare Pipelines into R2.
- Legacy raw chunk payloads are still accepted as `$snapshot` rows.

### Capture settings

Open **Replay → Capture settings** to enable console errors, failed network requests, or a recording rule. Both diagnostics are off by default. The reviewer credential is required to change settings. On Workers, settings use the project's existing `FLAG_CONFIG` Durable Object binding. Native deployments persist settings in the project's directory under `HOGFLARE_FLAGS_DIR`.

Before this upgrade, console capture was enabled by default. Enable **Console errors** in Capture settings to resume collecting error-level console messages. This setting applies to new uploads.

A rule starts uploading a session after the PostHog web SDK has seen both a matching URL path and an enabled flag. For example, enter `/checkout`, flag `new-checkout` and 25% to sample a quarter of eligible sessions. The URL matches that path and its descendants on any host. PostHog buffers earlier activity while waiting for the triggers. Sampling applies per session. Remove the rule to return to unrestricted recording. SDK opt-outs and client sampling overrides still apply.

The inspector lists console errors and failed fetch/XHR requests alongside product events. Click one to seek the recording and share its playhead. Each request shows its method, path, HTTP status (or network failure) and duration when available. The hosted recorder discards successes and strips headers, bodies, URL queries and fragments before upload. Every capture endpoint applies the same diagnostic filters to modern envelopes and decodable legacy chunks. Opaque legacy formats retain their original bytes. Console messages contain up to 512 characters and may include application-provided text.

If replay settings are temporarily unavailable, the SDK configuration disables recording until the server can read the project rule again. Ordinary capture events and DOM recording uploads continue, with recognized console and network diagnostics dropped during the outage.

## Replay API Config

Replay APIs require:

| Setting | Notes |
| --- | --- |
| `HOGFLARE_REPLAY_ACCOUNT_ID` | Cloudflare account id for the R2 SQL endpoint. |
| `HOGFLARE_REPLAY_BUCKET` | R2 bucket name backing the R2 Data Catalog warehouse. |
| `HOGFLARE_REPLAY_R2_SQL_TOKEN` | R2 SQL/Data Catalog token. Store as a secret. |
| `HOGFLARE_REPLAY_EVENTS_TABLE` | Optional Iceberg table. Defaults to `default.hogflare_events`. |
| `HOGFLARE_REPLAY_QUERY_LIMIT` | Maximum warehouse rows per query page, default `5000`. Exact recording lookups and funnel calculations can read multiple pages. |
| `HOGFLARE_REPLAY_R2_SQL_ENDPOINT` | Optional override used by tests and local demos. |

The token stays server-side in the Worker. The browser only calls Hogflare's replay API.

Product analytics has a separate first-class route and API. See [product analytics](product-analytics.md).

## Routes

- `/replay` serves the explorer UI.
- `/replay/api/sessions` selects recent session IDs before paging through all their chunks. Duration, first/last URL, and event counts use the full selected recordings. A `scan_limited` response means that more candidate sessions exist beyond the requested limit. The `event_name` filter matches a product occurrence in that exact project and session.
- `/replay/api/events` searches product events while excluding replay recording rows. Each event has its SDK occurrence time (`occurred_at`, falling back to ingestion when missing) and `recording_available`, which indicates that at least one matching chunk exists.
- `/replay/api/event-catalog` returns observed event names with occurrence counts, sorted by frequency. The optional `search` parameter matches part of a name, case-insensitively.
- `/replay/api/funnels` groups events in occurrence-time order for sessions that reached the first step. Supply `steps` as a JSON array to preserve event names containing punctuation. In `step_counts`, `reached` counts sessions that reached the step, and `dropped` counts those that stopped immediately before it, including stuck sessions. A one-based `step` with `cohort=reached` or `cohort=dropped` selects contributors. An optional `status` filters the session list.
- `/replay/api/friction` computes replay-derived signals such as rage clicks, dead clicks, form thrash, long idle gaps, repeated navigation, and deep scroll without follow-up.
- `/replay/api/person` joins a distinct ID's replay sessions and product events into one journey timeline.
- `/replay/api/sessions/:session_id` selects the project's exact session in the warehouse before applying a page limit. It reads all matching chunks with a time-and-UUID cursor, including older nested legacy recording formats and sessions spanning identification. The response includes rrweb `events`, derived `activity`, and `product_events` with offsets from the recording start. `availability` is `playable` for decodable data containing a full snapshot, `incomplete` for partially decodable recordings or those lacking a full snapshot, or `unavailable` when no rrweb events can be decoded. A missing recording returns HTTP 404.

## Filters

Funnel responses contain at most 100 whole entrant sessions and 4,000 step occurrences per page. Smaller configured warehouse page sizes can lower the occurrence limit. `population.examined_sessions` is the denominator for the page. When `population.complete` is false, the counts describe that page only. Pass `population.next_offset` as `session_offset` and `population.as_of` as `session_as_of` to continue with the same ingestion cutoff. The list's `limit` only changes how many contributors are displayed.

The explorer shows the number of complete entrant sessions covered by each partial-results page. Next and Previous use the same ingestion cutoff, including when you select a reached or dropped cohort. A shared page link reopens its original offset and cutoff. Change the funnel steps, date range, or population filters to start a new snapshot. Reload also starts fresh from the first page.

Each recording or occurrence read is bounded to 16 warehouse pages and 8 MiB of response data; expanded recording payloads have an 8 MiB decode budget. Named recording reads either finish, identify undecodable chunks in `availability`, or return a visible error. HTTP 422 identifies a query too large to return in full. The player receives expanded rrweb snapshots and mutation fields from PostHog's `cv: 2024-10` codec.

These query parameters can narrow replay reads:

- `api_key`
- `distinct_id`
- `session_id`
- `url`
- `event_name`
- `steps`
- `signal`
- `date_from`
- `date_to`
- `min_duration_secs`
- `max_duration_secs`
- `min_events`
- `max_events`
- `limit`

Session deep links use `session_id` plus a relative `at_ms`. To open a recording from an event, pass its RFC 3339 `occurred_at` as the session API's `event_at`. The server calculates the offset from the first rrweb timestamp and clamps it to the recording duration.

## Local Demo

Start the replay SQL demo stub:

```bash
REPLAY_DEMO_PORT=4666 bun scripts/replay_demo_stub.mjs
```

Start Hogflare against the stub:

```bash
APP_ADDR=127.0.0.1:4567 \
CLOUDFLARE_PIPELINE_ENDPOINT=http://127.0.0.1:4666/ \
HOGFLARE_REPLAY_ACCOUNT_ID=demo-account \
HOGFLARE_REPLAY_BUCKET=demo-bucket \
HOGFLARE_REPLAY_R2_SQL_TOKEN=demo-token \
HOGFLARE_REPLAY_R2_SQL_ENDPOINT=http://127.0.0.1:4666/ \
HOGFLARE_REPLAY_EVENTS_TABLE=default.hogflare_events \
HOGFLARE_REPLAY_QUERY_LIMIT=500 \
cargo run --bin hogflare
```

Open:

```text
http://127.0.0.1:4567/replay?api_key=phc_demo&distinct_id=replay-user&limit=100&session_id=demo-session-1&at_ms=1500
```
