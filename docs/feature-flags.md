# Feature flags

Open `/feature-flags` with reviewer access. The page lists the current project's flags. Choose one to edit its default rollout, change its release conditions, or enable it. New flags start disabled. **Evaluate draft** uses the same evaluation logic, stored person and group properties, and overrides as the SDK. The preview shows the result, matched rule, variant, and payload before publication.

**Publish changes** makes a new immutable revision immediately available through `/flags`, `/decide`, and the SDK configuration endpoint. Revision history includes the configuration first deployed through `HOGFLARE_FEATURE_FLAGS` as revision 0. Selecting an older revision shows its full definition. Restoring it creates a new revision and preserves the intervening changes. Concurrent edits based on a stale revision return HTTP 409 so a reviewer can reload and reapply their edit.

## Storage

On Workers, bind the SQLite-backed `FlagConfigDurableObject` as `FLAG_CONFIG` and apply its Wrangler migration. Each project gets a distinct Durable Object. The native server stores revisions under `.wrangler/state/flags` by default. Set `HOGFLARE_FLAGS_DIR` to place them on a persistent volume that supports atomic hard links. Namespaces within it use the configured project key. Deployment JSON remains the SDK configuration until the first managed publication. The first publication snapshots revision 0 for future restores. A managed configuration is authoritative across restarts and subsequent deployments. When storage is unavailable during a read, the SDK endpoint reports failure.

## Release conditions

For each release condition in order, Hogflare checks property filters, then the rollout. A person excluded by a condition's percentage can qualify through a later condition. Set `filters.early_exit` to `true` on a PostHog-shaped flag (or top-level `early_exit` on a Hogflare-shaped definition) to stop on that percentage miss. Missing group identity and property mismatches continue to later conditions.

An omitted `aggregation_group_type_index` on a condition inherits the flag's targeting. An integer selects a group through the configuration's `group_type_mapping`. An explicit `null` targets the person, including in a flag whose default target is a group.

Rollout uses the first 60 bits of SHA-1 over the flag key, a period, the person or group identifier, and the optional salt. It divides that integer by `0x0fffffffffffffff` and scales to a percentage. Variant selection uses the same calculation with the salt `variant`. A person's bucket stays fixed across release conditions. [PostHog release conditions](https://posthog.com/docs/feature-flags/creating-feature-flags#release-conditions)

## Server SDK local evaluation

Generate a dedicated random project secret with `printf 'phx_%s\n' "$(openssl rand -hex 32)"` in your secret management workflow. Give the same value to Hogflare as `HOGFLARE_LOCAL_FLAG_SECRET` and to the server process running the SDK. For the native receiver, set it in the receiver's environment. On Cloudflare, set it with `bunx wrangler secret put HOGFLARE_LOCAL_FLAG_SECRET`. The deployment must also set `POSTHOG_API_KEY` to its public project key.

```js
import { PostHog } from 'posthog-node'

const posthog = new PostHog(process.env.POSTHOG_API_KEY, {
  host: process.env.HOGFLARE_URL,
  secretKey: process.env.HOGFLARE_LOCAL_FLAG_SECRET,
})
const flags = await posthog.evaluateFlags('user-123', {
  groups: { company: 'acme' },
  groupProperties: { company: { plan: 'enterprise' } },
})
const enabled = flags.isEnabled('checkout')
```

```python
import os
from posthog import Posthog

posthog = Posthog(
    os.environ["POSTHOG_API_KEY"],
    host=os.environ["HOGFLARE_URL"],
    secret_key=os.environ["HOGFLARE_LOCAL_FLAG_SECRET"],
)
flags = posthog.evaluate_flags(
    "user-123",
    groups={"company": "acme"},
    group_properties={"company": {"plan": "enterprise"}},
)
enabled = flags.is_enabled("checkout")
```

Node versions before 5.40.0 use `personalApiKey` and older Python clients use `personal_api_key` for the same credential. Keep that credential in server-side code and use HTTPS outside loopback. [PostHog local evaluation guide](https://posthog.com/docs/feature-flags/local-evaluation)

The SDK polls `GET /flags/definitions?token=<public-project-key>&send_cohorts`, or `GET /api/feature_flag/local_evaluation/` on an older SDK, with the secret in an Authorization bearer header. The definitions are private and conditional requests return HTTP 304 while the published revision is unchanged. Drafts stay in the reviewer API. Publishing, disabling, deleting, and rolling back a flag take effect in each client after its next successful poll. Node's `reloadFeatureFlags()` and Python's `load_feature_flags()` can refresh definitions explicitly.

Local evaluation supports person and group bucketing, release-rule fallthrough, stable variants, JSON variant payloads, string equality or inclusion, and `is_set`. Pass the required person and group properties when evaluating flags from your server. When an SDK cannot resolve a required property from the supplied context, it can use `/flags` to evaluate against Hogflare's stored properties. Use scalar strings for string targeting. Early exit, mixed person and group conditions in the same flag, ambiguous fallthrough across different variant overrides, per-condition variant distributions, custom salts, evaluation contexts, and other unsupported filters are evaluated remotely. SDKs report Hogflare's remote-only definitions as requiring experience continuity. Strict local evaluation leaves those flags unresolved.

To rotate access, replace the receiver secret, then update and restart SDK clients with the new credential. Removing the secret disables definition retrieval. Node 5.34.1 and 6.2.1 retain any snapshot already in memory after an HTTP 401, so restart clients using the old credential to discard downloaded definitions. For a flag that must stop serving, publish it as disabled and allow clients to poll before retiring their credential. Remote flag evaluation remains available through the normal project-token contract.

## Reviewer API

| Method | Path | Request |
| --- | --- | --- |
| GET | `/feature-flags/api/config` | Current revision and write availability |
| PUT | `/feature-flags/api/config` | `{"expected_revision":0,"configuration":{"flags":[{"key":"checkout","active":true}]}}` |
| POST | `/feature-flags/api/preview` | `{"configuration":{"flags":[{"key":"checkout"}]},"context":{"distinct_id":"example-user","flag_keys_to_evaluate":["checkout"]}}`. Omit configuration to preview live flags |
| GET | `/feature-flags/api/history` | Up to 20 newest revisions. Pass `before` with the oldest returned revision for the next page |
| GET | `/feature-flags/api/history/:revision` | Full historical configuration |
| POST | `/feature-flags/api/rollback` | `{"expected_revision":3,"revision":1}` |

## Experiments

Open **Experiments** with reviewer access and select an enabled person-level multivariate flag. An experiment uses all 2–8 variants on that flag and one shared split across its targeting rules. Choose the control, assign each variant a positive share totaling 100%, enter a primary conversion event and a guardrail event such as `$exception`, and set a 1–720 hour outcome window.

Starting enrollment publishes the allocation and updates the selected flag's version. During enrollment and follow-up, the flag's definition is held in place while other flags can still be published. Stopping closes enrollment and leaves the split in place for one outcome window. After follow-up, **Publish variant** gives the selected variant 100% of eligible traffic. It checks the current flag revision and the original experiment flag definition before publishing. It preserves targeting, rollout, payloads, and other flags. Draft and stop changes use the same project-scoped revision journal as flag publications. They appear as experiment settings in revision history without adding deployment markers.

Results use project-scoped `$feature_flag_called` events and the warehouse's identity links. The first eligible exposure assigns a person to an arm. A conversion or guardrail event counts once per person during the interval after that exposure, even if the event comes from another session or a linked ID. Only people whose full outcome window has elapsed enter the rates. Calls reporting a mismatched flag version, a pre-start evaluation time, a local override, or a bootstrap value are excluded from enrollment. People with conflicting variants stay in their first arm and are counted as mixed. Unversioned exposures are shown with a data quality warning. Warehouse delays and identity updates can change counts.

The reviewer shows lift against the control, a sample-ratio check, and separate guardrail rates and changes. After follow-up, Newcombe intervals for percentage-point differences use a Bonferroni adjustment across all control comparisons and both outcomes. Intervals require at least 30 mature people in every arm and passing exposure checks, including a Pearson sample-ratio test with at least five expected people per arm and a mismatch threshold of `p < 0.01`. Publishing a variant is a reviewer decision.

Experiment management needs a persistent flag store. Results need the DuckDB query service and normally captured SDK exposure and outcome events. On Workers, deploy the query service with the experiment-enabled Worker bundle.
