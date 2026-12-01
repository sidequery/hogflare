# Feature flags

Open `/feature-flags` with reviewer access. The page lists the current project's flags. Choose one to edit its default rollout, change its release conditions, or enable it. New flags start disabled. **Evaluate draft** uses the same evaluation logic, stored person and group properties, and overrides as the SDK. The preview shows the result, matched rule, variant, and payload before publication.

**Publish changes** makes a new immutable revision immediately available through `/flags`, `/decide`, and the SDK configuration endpoint. Revision history includes the configuration first deployed through `HOGFLARE_FEATURE_FLAGS` as revision 0. Selecting an older revision shows its full definition. Restoring it creates a new revision and preserves the intervening changes. Concurrent edits based on a stale revision return HTTP 409 so a reviewer can reload and reapply their edit.

## Storage

On Workers, bind the SQLite-backed `FlagConfigDurableObject` as `FLAG_CONFIG` and apply its Wrangler migration. Each project gets a distinct Durable Object. The native server stores revisions under `.wrangler/state/flags` by default. Set `HOGFLARE_FLAGS_DIR` to place them on a persistent volume that supports atomic hard links. Namespaces within it use the configured project key. Deployment JSON remains the SDK configuration until the first managed publication. The first publication snapshots revision 0 for future restores. A managed configuration is authoritative across restarts and subsequent deployments. When storage is unavailable during a read, the SDK endpoint reports failure.

## Release conditions

For each release condition in order, Hogflare checks property filters, then the rollout. A person excluded by a condition's percentage can qualify through a later condition. Set `filters.early_exit` to `true` on a PostHog-shaped flag (or top-level `early_exit` on a Hogflare-shaped definition) to stop on that percentage miss. Missing group identity and property mismatches continue to later conditions.

An omitted `aggregation_group_type_index` on a condition inherits the flag's targeting. An integer selects a group through the configuration's `group_type_mapping`. An explicit `null` targets the person, including in a flag whose default target is a group.

Rollout uses the first 60 bits of SHA-1 over the flag key, a period, the person or group identifier, and the optional salt. It divides that integer by `0x0fffffffffffffff` and scales to a percentage. Variant selection uses the same calculation with the salt `variant`. A person's bucket stays fixed across release conditions. [PostHog release conditions](https://posthog.com/docs/feature-flags/creating-feature-flags#release-conditions)

## Reviewer API

| Method | Path | Request |
| --- | --- | --- |
| GET | `/feature-flags/api/config` | Current revision and write availability |
| PUT | `/feature-flags/api/config` | `{"expected_revision":0,"configuration":{"flags":[{"key":"checkout","active":true}]}}` |
| POST | `/feature-flags/api/preview` | `{"configuration":{"flags":[{"key":"checkout"}]},"context":{"distinct_id":"example-user","flag_keys_to_evaluate":["checkout"]}}`. Omit configuration to preview live flags |
| GET | `/feature-flags/api/history` | Up to 20 newest revisions. Pass `before` with the oldest returned revision for the next page |
| GET | `/feature-flags/api/history/:revision` | Full historical configuration |
| POST | `/feature-flags/api/rollback` | `{"expected_revision":3,"revision":1}` |
