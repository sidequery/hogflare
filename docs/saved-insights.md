# Saved insights

Save an analytics query with a name, then share its `/analytics?insight=<id>` link with another reviewer of the same project. The link reopens the query definition and its filters against current warehouse data. The saved definition is immutable. Saving a changed query creates a new link.

The Worker stores insights in the `INSIGHTS` Durable Object binding, with one object per project. The native server stores them under `.wrangler/state/insights` in its working directory. Set `HOGFLARE_INSIGHTS_DIR` to a persistent local volume when running the native application. The query subprocess does not need that volume. The application obtains the project from its reviewer configuration.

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
