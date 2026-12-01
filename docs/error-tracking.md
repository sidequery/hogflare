# Error tracking

Open **Errors** after connecting the analytics query service. The inbox reads the same Iceberg exception and person history as the `error_issues` and `error_events` models. Reviewer access and a configured project are required. Use the same `POSTHOG_TEAM_ID` as ingest and historical imports.

## Triage an exception

1. Select a status and search by message, exception type, function, or fingerprint. Sort by distinct affected people, last occurrence, or change in occurrence count between the trailing seven days and the preceding seven days.
2. Open an issue and select an occurrence. The address includes its fingerprint and event UUID, so a teammate with reviewer access can return to that exact event even if newer exceptions arrive.
3. Inspect its captured exception chain, stack, release, user, URL, and time. Uploaded source maps show the original source alongside the generated frame. **Watch at exception** opens the recording at the event's capture time when a session was attached. [Source-map uploads](source-maps.md)
4. Resolve, ignore, or reopen the issue. The Worker appends a trusted status event to the pipeline. The current page acknowledges the write immediately. Other readers see it after the warehouse sink publishes it.

## Grouping and project scope

An explicit `$exception_fingerprint` takes precedence. The fallback fingerprint combines exception type, a normalized message, and a stack frame. It prefers the last frame marked `in_app` and otherwise uses the last captured frame. Message normalization replaces decimal numbers, addresses written in hexadecimal, and UUIDs. Filename normalization drops directory, query string and hexadecimal bundle-hash suffix, and grouping omits line numbers. Distinct functions or unnormalized dynamic text can still produce separate groups. Set an explicit fingerprint for application-specific grouping.

The models resolve historical status events written against the previous generated fingerprint. Retries with the same project, team, and SDK event UUID count once. The inbox's affected-person count uses the resolved identity where available.

| Reviewer endpoint | Purpose |
| --- | --- |
| `GET /errors/api/inbox` | Search, filter by `status` (active, resolved, ignored, all), and choose `sort` (people, change, latest). |
| `GET /errors/api/occurrences?fingerprint=…` | Browse occurrences in reverse event time. Supply `occurrence` to retrieve a particular UUID. |
| `POST /errors/api/status` | Submit JSON with `fingerprint`, `status`, and optional `reason`. The reviewer gateway supplies project scope. |

Both list endpoints accept `limit` (1–100) and `offset`, and return `next_offset` while more results are available. The existing debug-token API remains available to automation at `PATCH /errors/api/issues/:fingerprint/status`. It requires the configured admin token and a project key matching the deployment.
