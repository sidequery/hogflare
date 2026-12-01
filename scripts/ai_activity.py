"""Warehouse queries for the AI and MCP activity explorer."""

PAGE_SIZE = 50

# project_events is bound to the deployment's project by SidemanticAnalytics.
# Keep the team scope explicit, including on single-trace reads and evidence joins.
SOURCE = """
with events as (
    select uuid, event, distinct_id, properties, coalesce(timestamp, created_at) as event_time,
           coalesce(nullif(properties ->> '/$session_id', ''), properties ->> 'session_id',
                    context ->> 'session_id') as session_id,
           nullif(properties ->> '/$ai_trace_id', '') as trace_id
    from project_events where team_id is not distinct from $team and api_key = $project
        and event in ('$ai_generation', '$ai_span', '$ai_trace', '$mcp_tool_call')
    qualify uuid is null or row_number() over (partition by uuid order by created_at, timestamp) = 1
), activity as (
    select *, case when trace_id is not null then 'trace'
                   when event = '$mcp_tool_call' and session_id is not null then 'session'
                   else 'event' end as group_type,
           coalesce(trace_id, case when event = '$mcp_tool_call' then session_id end, uuid) as group_id,
           properties ->> '/$mcp_tool_name' as tool,
           properties ->> '/$mcp_client_name' as client,
           properties ->> '/$ai_model' as model,
           case when event = '$mcp_tool_call' then try_cast(properties ->> '/$mcp_is_error' as boolean)
                else coalesce(try_cast(properties ->> '/$ai_is_error' as boolean),
                              coalesce(try_cast(properties ->> '/$ai_http_status' as integer) >= 400, false)
                              or nullif(properties ->> '/$ai_error', '') is not null) end as failed,
           case when event = '$mcp_tool_call' then try_cast(properties ->> '/$mcp_duration_ms' as double)
                else 1000 * try_cast(properties ->> '/$ai_latency' as double) end as raw_ms,
           case when isfinite(raw_ms) and raw_ms >= 0 then raw_ms end as duration_ms,
           case when event = '$ai_generation' then try_cast(properties ->> '/$ai_input_tokens' as bigint) end as input_tokens,
           case when event = '$ai_generation' then try_cast(properties ->> '/$ai_output_tokens' as bigint) end as output_tokens,
           case when event = '$ai_generation' then coalesce(
               try_cast(properties ->> '/$ai_total_cost_usd' as double),
               list_sum([try_cast(properties ->> '/$ai_input_cost_usd' as double),
                         try_cast(properties ->> '/$ai_output_cost_usd' as double),
                         try_cast(properties ->> '/$ai_request_cost_usd' as double),
                         try_cast(properties ->> '/$ai_web_search_cost_usd' as double)])
           ) end as raw_cost,
           case when isfinite(raw_cost) and raw_cost >= 0 then raw_cost end as cost_usd
    from events
)
"""

METRICS = """
count(*) as calls, count(*) filter (where failed) as failures,
quantile_cont(duration_ms, 0.95) as p95_ms, sum(input_tokens) as input_tokens,
sum(output_tokens) as output_tokens, sum(cost_usd) as cost_usd, count(cost_usd) as priced_calls
"""


def rows(con, sql, params):
    result = con.execute(SOURCE + sql, params)
    columns = [c[0] for c in result.description]
    return [dict(zip(columns, row)) for row in result.fetchall()]


def query_activity(con, error_sql, query):
    params = {"team": query.get("team_id"), "project": query["api_key"]}
    offset = max(0, int(query.get("offset") or 0))
    if query.get("group_type") is not None:
        kind, key = query["group_type"], query.get("group_id")
        if kind not in {"trace", "session", "event"} or not key:
            raise ValueError("Choose a trace, MCP session, or event")
        params.update(kind=kind, key=key, offset=offset)
        timeline = rows(con, f"""
            , selected as (
                select * from activity where group_type = $kind and group_id = $key
            ), exceptions as (
                select e.uuid, e.event_time, e.actor_id, e.session_id, e.issue_fingerprint, e.exception_type
                from ({error_sql}) e
                where e.api_key = $project and e.team_id is not distinct from $team and
                      (($kind = 'trace' and (e.properties ->> '/$ai_trace_id') = $key)
                       or ($kind = 'session' and e.session_id = $key)) and exists (from selected)
            ), timeline as (
                select uuid, event, distinct_id, session_id, event_time, duration_ms, failed,
                       coalesce(tool, properties ->> '/$ai_span_name', properties ->> '/$ai_trace_name', model) as name,
                       client,
                       properties ->> '/$ai_span_id' as span_id, properties ->> '/$ai_parent_id' as parent_id,
                       input_tokens, output_tokens, cost_usd, null as issue
                from selected
                union all
                select uuid, '$exception', actor_id, session_id, event_time, null, true,
                       exception_type, null, null, null, null, null, null, issue_fingerprint from exceptions
            )
            select * exclude(event_time), strftime(event_time, '%Y-%m-%dT%H:%M:%S.%fZ') as event_time,
                   exists (from project_events r where r.api_key = $project and r.team_id is not distinct from $team
                           and r.event in ('$snapshot', '$snapshot_items')
                           and coalesce(r.properties ->> 'session_id', r.properties ->> 'sessionId',
                                        r.properties ->> '/$session_id', r.properties ->> 'recording_id',
                                        r.properties ->> 'session_recording_id', r.properties ->> '/data/session_id',
                                        r.properties ->> '/data/sessionId', r.properties ->> '/data/$session_id',
                                        r.properties ->> '/data/metadata/session_id', r.properties ->> '/data/metadata/sessionId',
                                        r.properties ->> '/data/metadata/$session_id', r.distinct_id) = timeline.session_id) as has_replay
            from timeline order by timeline.event_time, uuid, event, distinct_id, name
            limit {PAGE_SIZE + 1} offset $offset
        """, params)
        return {"timeline": timeline[:PAGE_SIZE], "next_offset": offset + PAGE_SIZE if len(timeline) > PAGE_SIZE else None}
    days = int(query.get("days") or 7)
    if days not in (1, 7, 30, 90):
        raise ValueError("Unsupported activity window")
    params["days"] = days
    window = ", recent as (select * from activity where event_time between now() - $days * interval '1 day' and now()) "
    if query.get("dimension") is not None:
        dimension = query["dimension"]
        if dimension not in {"tool", "client"}:
            raise ValueError("Choose a tool or client")
        calls = rows(con, window + f"""
            select uuid, tool, client, failed, duration_ms, distinct_id, group_type, group_id,
                   strftime(event_time, '%Y-%m-%dT%H:%M:%S.%fZ') as call_time
            from recent where event = '$mcp_tool_call' and {dimension} is not distinct from $label
                and (not $failures_only or failed)
            order by event_time desc, uuid, distinct_id, tool, client limit {PAGE_SIZE + 1} offset $offset
        """, {**params, "label": query.get("label"), "failures_only": bool(query.get("failures_only")), "offset": offset})
        return {"calls": calls[:PAGE_SIZE], "next_offset": offset + PAGE_SIZE if len(calls) > PAGE_SIZE else None}
    # Each grouping has its own top 50 and its own latency population.
    breakdown = rows(con, window + f"""
        , groups as (
            select 'tool' as kind, tool as label, {METRICS} from recent where event = '$mcp_tool_call' group by tool
            union all
            select 'client', client, {METRICS} from recent where event = '$mcp_tool_call' group by client
            union all
            select 'model', model, {METRICS} from recent where event = '$ai_generation' group by model
        )
        select * from groups qualify row_number() over (partition by kind order by calls desc, label) <= 50
        order by kind, calls desc, label
    """, params)
    runs = rows(con, window + f"""
        select group_type, group_id, strftime(max(event_time), '%Y-%m-%dT%H:%M:%S.%fZ') as last_seen,
               count(*) as events, count(*) filter (where failed) as failures,
               count(distinct distinct_id) as people
        from recent where group_id is not null group by group_type, group_id
        order by max(event_time) desc, group_type, group_id limit {PAGE_SIZE + 1} offset $offset
    """, {**params, "offset": offset})
    return {"breakdown": breakdown, "runs": runs[:PAGE_SIZE], "next_offset": offset + PAGE_SIZE if len(runs) > PAGE_SIZE else None}
