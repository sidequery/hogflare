# Saved insights

Save an analytics query with a name, then share its `/analytics?insight=<id>` link with another reviewer of the same project. The link reopens the query definition and its filters against current warehouse data. The saved definition is immutable. Saving a changed query creates a new link.

The Worker stores insights in the `INSIGHTS` Durable Object binding, with one object per project. The native server stores them under `.wrangler/state/insights` in its working directory. Set `HOGFLARE_INSIGHTS_DIR` to a persistent local volume when running the native application. The query subprocess does not need that volume. The application obtains the project from its reviewer configuration.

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
