# PostHog Compatibility

## SDK Config

### Browser

```js
import posthog from "posthog-js";

posthog.init("<project_api_key>", {
  api_host: "https://<your-worker>.workers.dev",
  capture_pageview: true,
});
```

### Server

```js
import { PostHog } from "posthog-node";

const client = new PostHog("<project_api_key>", {
  host: "https://<your-worker>.workers.dev",
});

client.capture({
  distinctId: "user_123",
  event: "purchase",
  properties: { amount: 29.99 },
});

await client.shutdown();
```

### Other SDKs

Set the SDK's host/base URL to the Worker and use the deployed project's public token. A configured `POSTHOG_API_KEY` binds each ingestion, feature evaluation and remote configuration request to that project. Deploy a separate Worker and Durable Object namespace for each project.

| Client | Capture protocol | Repository integration coverage |
| --- | --- | --- |
| JS Web 1.373.4 | Legacy browser capture | Browser SDK capture, identity, groups, exceptions, and replay recording using the standard bundle and a separate page origin |
| Node 5.34.1 | Legacy batch | Capture, groups and remote flag evaluation |
| Node 6.2.1 | Capture v1 | Analytics and AI lanes using the official Node SDK |
| Python 8.6.0 | Capture v1 | Analytics and AI lanes using the official Python SDK (`uv run --script tests/validate_python_sdk.py --binary target/debug/hogflare`) |
| iOS 4.2.1 | Capture v1 | An official SDK flush on iOS Simulator reaches the analytics pipeline with its UUID, user and custom property. See the [simulator check](#ios-simulator-check). |
| Go 2, Rust 1, Android 4, Flutter 6, Kotlin Multiplatform 0.12 | Capture v1 | Shared wire protocol; no SDK-specific integration suite in this repository |

PostHog publishes the versions that select each capture protocol in its [SDK matrix](https://posthog.com/docs/libraries#sdk-versions-and-capture-v1).

### iOS simulator check

On Apple silicon with Swift 6.2 or later, set `HOGFLARE_IOS_SIMULATOR` to a booted test simulator's UDID. From the repository root, build the pinned SDK fixture and run the native router against a local pipeline receiver.

```sh
export HOGFLARE_IOS_SIMULATOR="<test-simulator-udid>"
scratch="$PWD/target/ios-client"
swift build --package-path tests/ios_client --scratch-path "$scratch" \
  --sdk "$(xcrun --sdk iphonesimulator --show-sdk-path)" \
  --triple arm64-apple-ios15.0-simulator --product HogflareMobileCapture
HOGFLARE_IOS_CLIENT="$scratch/out/Products/Debug-iphonesimulator/HogflareMobileCapture" \
  mbx test --locked --test ios_capture -- --ignored
```

### Capture v1

`POST /i/v1/analytics/events` and `POST /i/v1/ai/events` accept the bearer project token, request ID, attempt, request timestamp, SDK info, user agent and a JSON batch with a creation timestamp and per-event UUIDs. Both endpoints accept gzip, deflate, Brotli and Zstandard. Results are keyed by canonical event UUID. Invalid requests fail before any rows are written. Content errors drop the affected events individually. Repeated UUIDs within a batch keep the first event and report the duplicate count. Temporary pipeline failures return `retry` for the valid events sent to that pipeline. See the [upstream wire format](https://posthog.com/docs/api/capture-v1).

The raw pipeline is at-least-once. A retry keeps the original UUID, including after an ambiguous network acknowledgment. Use the project and UUID together as the warehouse event identity. The AI endpoint captures ordinary-sized AI event rows; Hogflare does not provide PostHog's AI observability product. Cookieless events requesting PostHog's server-side anonymization are dropped with `cookieless_mode_not_enabled`.

## Ingestion Endpoints

- `/capture` accepts single event payloads.
- `/identify` links and updates people.
- `/alias` creates aliases.
- `/batch` accepts mixed event payloads.
- `/e` accepts browser event payloads.
- `/i/v0/e` accepts PostHog error tracking event payloads.
- `/engage` accepts people updates.
- `/groups` accepts `$groupidentify` payloads.
- `/s` accepts session replay payloads.

## Error Tracking

PostHog SDK error tracking is supported through normal capture ingestion. `posthog.captureException(error, properties)` sends a `$exception` event with `$exception_list`, stack frames, mechanism metadata, optional `$exception_steps`, and any custom properties; Hogflare forwards those fields unchanged to the pipeline.

The documented PostHog manual ingestion endpoint `/i/v0/e/` is also available and uses the same browser event normalization as `/e/`. SDK remote config advertises exception autocapture support and serves the `exception-autocapture.js` helper expected by `posthog-js`.

Error tracking semantic models:

- `error_events` normalizes `$exception` rows into exception type, value, stack frame, fingerprint, user, session, URL, SDK, and grouping fields.
- `error_issues` groups exception events into issue rollups with first/last seen, event count, affected users, affected sessions, latest sample, and status.

The [Errors inbox](error-tracking.md) lets signed-in reviewers inspect occurrences and set an issue to `active`, `resolved`, or `ignored`. Each update appends a trusted `$error_issue_status` event. The `error_issues` model uses the latest trusted status for the project. Automation can also use `PATCH /errors/api/issues/:fingerprint/status` with the deployment's `api_key` and an `x-hogflare-debug-token` header matching `PERSON_DEBUG_TOKEN`. Client-captured events named `$error_issue_status` are retained as ordinary events and cannot change issue state.

## Persons

Identify, capture `$set` / `$set_once` / `$unset`, and alias events update a person record stored in a Durable Object. The record tracks distinct ID aliases, person properties, and a sequential `id` plus a UUID.

Events include:

- `person_id`
- `person_created_at`
- `person_properties`

The Durable Object is the source of truth for the current person record. When `CLOUDFLARE_PERSONS_PIPELINE_ENDPOINT` is configured, Hogflare also writes append-only person snapshots to the persons pipeline so the state is queryable in Iceberg.

## Groups

- `/groups` (`$groupidentify` payloads) are forwarded.
- Group properties are stored in a Group DO and attached to events as `group_properties`.
- Group slots (`group0`..`group4`) are mapped by `POSTHOG_GROUP_TYPE_0..4`.

## Feature Flags

Feature flags and SDK remote config are evaluated in the Worker and exposed via `/array/:token/config`, `/decide`, and `/flags`.

Server SDKs can poll authenticated flag definitions at `/flags/definitions` and the older `/api/feature_flag/local_evaluation/` route. See the [configuration and supported rules for local evaluation](feature-flags.md#server-sdk-local-evaluation).

`HOGFLARE_FEATURE_FLAGS` supplies the initial configuration. Reviewers can edit flags, preview evaluations and publish revisions in the [feature flag editor](feature-flags.md). The initial JSON accepts either form:

- `{ "flags": [ ... ] }`
- `[ ... ]`

Supported fields per flag:

| Field | Type | Notes |
| --- | --- | --- |
| `key` | string | Flag key |
| `active` | bool | Defaults to `true` |
| `type` | `"boolean"` or `"multivariate"` | Defaults to boolean |
| `rollout_percentage` | number | 0 to 100 |
| `variants` | array | `[{ key, rollout_percentage, payload? }]` |
| `payload` | JSON | Used for boolean flags |
| `variant_payloads` | map | `{ "variant_key": { ... } }` |
| `conditions` | array | See filters below |
| `group_type` | string | Enables group-based rollout |
| `evaluation_environments` | array | Optional environment gating |
| `salt` | string | Optional bucketing salt |
| `id`, `version`, `description` | metadata | Returned in flag details |

Filters support these operators:

- `eq` (default), `is_not`
- `in`, `not_in`
- `contains`
- `regex`
- `is_set`
- `gt`, `gte`, `lt`, `lte`

Value comparisons coerce strings, booleans, and numbers when possible. For example, `"21"` can be compared with `18`.

Request fields honored by `/flags` and `/decide`:

- `flag_keys_to_evaluate`
- `evaluation_environments`
- `person_properties`
- `group_properties`
- `groups`

## Bucketing

See [feature flag management](feature-flags.md) for bucketing, release conditions, evaluation preview, revision history and rollback.

Example:

```json
{
  "flags": [
    {
      "key": "pro-flag",
      "active": true,
      "rollout_percentage": 100,
      "id": 12,
      "version": 3,
      "description": "Pro users",
      "salt": "pro-flag-salt",
      "conditions": [
        {
          "properties": [
            { "key": "plan", "value": ["pro", "enterprise"], "operator": "in" },
            { "key": "age", "value": 18, "operator": "gte" }
          ]
        }
      ],
      "payload": { "tier": "pro" }
    }
  ]
}
```

Limitations: cohorts and event-based filters are not supported.

## HMAC Signing

If `POSTHOG_SIGNING_SECRET` is set, requests must include a valid signature.

```bash
payload='[
  {
    "api_key": "phc_example",
    "event": "purchase",
    "distinct_id": "user_12345",
    "properties": { "amount": 29.99 }
  }
]'

signature=$(printf '%s' "$payload" | openssl dgst -sha256 -hmac "$POSTHOG_SIGNING_SECRET" | awk '{print $2}')

curl -X POST https://<your-worker>.workers.dev/capture \
  -H "Content-Type: application/json" \
  -H "X-POSTHOG-SIGNATURE: sha256=$signature" \
  -d "$payload"
```

`X-HUB-SIGNATURE` with `sha1=` is also accepted for GitHub-style webhook compatibility.

## Enrichment

Hogflare adds Cloudflare request data into `properties` when those keys are not already present:

- `$ip` from `CF-Connecting-IP`
- `$geoip_*` from Cloudflare request metadata
- `cf_*` fields: `cf_asn`, `cf_as_organization`, `cf_colo`, `cf_metro_code`, `cf_ray`
