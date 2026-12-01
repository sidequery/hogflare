"""Issue and occurrence reads over the same bound models used by analytics."""

from datetime import datetime, timezone
import json
import sqlite3

from issue_sourcemaps import symbolicate


SORT_COLUMNS = {
    "people": "affected_users desc, last_seen_at desc",
    "change": "(recent_count - previous_count) desc, affected_users desc",
    "latest": "last_seen_at desc, affected_users desc",
}


def query_issues(con, events_sql, issues_sql, query):
    project = query.get("api_key")
    if not project:
        raise ValueError("Issue queries require a project")
    team = query.get("team_id")
    limit = min(max(int(query.get("limit") or 30), 1), 100)
    offset = max(int(query.get("offset") or 0), 0)
    scope = "api_key = ? and team_id is not distinct from ?"
    params = [project, team]
    if query["view"] == "inbox":
        sort = SORT_COLUMNS[query.get("sort") or "people"]
        if query.get("fingerprint"):
            scope += " and issue_fingerprint = ?"
            params.append(query["fingerprint"])
        status = query.get("status") or "active"
        if status != "all":
            scope += " and status = ?"
            params.append(status)
        search = (query.get("search") or "").strip()
        if search:
            scope += " and contains(lower(concat_ws(' ', exception_type, exception_value, top_frame_function, issue_fingerprint)), lower(?))"
            params.append(search)
        sql = f"""
            select issue_fingerprint, status, exception_type, exception_value, latest_url,
                   last_seen_at, event_count, affected_users, affected_sessions, recent_count, previous_count
            from ({issues_sql}) where {scope}
            order by {sort}, issue_fingerprint
            limit ? offset ?
        """
        key = "issues"
    elif query["view"] == "occurrences":
        scope += " and issue_fingerprint = ?"
        params.append(query["fingerprint"])
        if query.get("occurrence"):
            scope += " and uuid = ?"
            params.append(query["occurrence"])
        sql = f"""
            select uuid, event_time, issue_fingerprint, actor_id, identity_id, session_id, current_url,
                   exception_type, exception_value, exception_level, release, exception_list
            from ({events_sql}) where {scope}
            order by event_time desc, uuid desc limit ? offset ?
        """
        key = "occurrences"
    else:
        raise ValueError("Unknown issue view")

    result = con.execute(sql, [*params, limit + 1, offset])
    columns = [c[0] for c in result.description]
    rows = [dict(zip(columns, row)) for row in result.fetchall()]
    more = len(rows) > limit
    rows = rows[:limit]
    for row in rows:
        for field in ("event_time", "last_seen_at"):
            value = row.get(field)
            if isinstance(value, datetime):
                if value.tzinfo is None:
                    value = value.replace(tzinfo=timezone.utc)
                row[field] = value.astimezone(timezone.utc).isoformat()
        if key == "occurrences":
            exceptions = row.pop("exception_list")
            exceptions = json.loads(exceptions) if isinstance(exceptions, str) else exceptions
            row["exceptions"] = [item for item in exceptions if isinstance(item, dict)] if isinstance(exceptions, list) else []
            for item in row["exceptions"]:
                stack = item.get("stacktrace")
                if isinstance(stack, dict) and isinstance(stack.get("frames"), list):
                    frames = [f for f in stack["frames"] if isinstance(f, dict)]
                    try:
                        stack["frames"] = symbolicate(frames, row["release"], project)
                    except (OSError, sqlite3.Error):
                        # A missing artifact store must not hide the captured stack.
                        stack["frames"] = frames
                        row["source_map_unavailable"] = True
    return {key: rows, "next_offset": offset + limit if more else None}
