"""Complete, person-level ordered funnels over the canonical event model."""

import re
from datetime import datetime, timedelta, timezone
from urllib.parse import urlencode

from product_analytics_sidemantic import utc_timestamp


MAX_STEPS = 10
MAX_WINDOW_HOURS = 24 * 90
MAX_BUCKETS = 4_000
BREAKDOWN_LIMIT = 25
GRANULARITIES = ("day", "week", "month")
# In precedence order of replay.rs SESSION_PATHS. Older imports may use these
# locations or store the recording key as the snapshot's distinct ID.
RECORDING_SESSION_PATHS = (
    "/session_id", "/sessionId", "/$session_id", "/recording_id", "/session_recording_id",
    "/data/session_id", "/data/sessionId", "/data/$session_id",
    "/data/metadata/session_id", "/data/metadata/sessionId", "/data/metadata/$session_id",
)


def text(value, field, maximum, *, allow_empty=False):
    if not isinstance(value, str) or len(value) > maximum or "\x00" in value or (not allow_empty and not value.strip()):
        raise ValueError(f"invalid funnel {field}")
    return value


def integer(value, field, low, high):
    if isinstance(value, str) and re.fullmatch(r"[0-9]{1,12}", value):
        value = int(value)
    if type(value) is not int or not low <= value <= high:
        raise ValueError(f"funnel {field} must be an integer from {low} to {high}")
    return value


def validate_definition(value):
    if not isinstance(value, dict) or value.keys() - {"steps", "window_hours", "granularity", "breakdown_property"}:
        raise ValueError("invalid funnel definition")
    steps = value.get("steps")
    if not isinstance(steps, list) or not 2 <= len(steps) <= MAX_STEPS:
        raise ValueError(f"a funnel requires 2 to {MAX_STEPS} steps")
    normalized_steps = []
    for step in steps:
        if not isinstance(step, dict) or step.keys() - {"event", "property_key", "property_value"}:
            raise ValueError("invalid funnel step")
        normalized = {"event": text(step.get("event"), "event name", 255)}
        if "property_key" in step or "property_value" in step:
            normalized["property_key"] = text(step.get("property_key"), "property name", 255)
            normalized["property_value"] = text(step.get("property_value"), "property value", 1024, allow_empty=True)
        normalized_steps.append(normalized)
    granularity = value.get("granularity", "day")
    if granularity not in GRANULARITIES:
        raise ValueError("invalid funnel trend granularity")
    definition = {
        "steps": normalized_steps,
        "window_hours": integer(value.get("window_hours", 24), "window hours", 1, MAX_WINDOW_HOURS),
        "granularity": granularity,
    }
    if value.get("breakdown_property") is not None:
        definition["breakdown_property"] = text(value["breakdown_property"], "breakdown property", 255)
    return definition


def pointer(key):
    return "/" + key.replace("~", "~0").replace("/", "~1") if key is not None else None


def utc(value):
    return value.replace(tzinfo=timezone.utc).isoformat() if value is not None else None


def bucket_start(value, granularity):
    day = value.replace(hour=0, minute=0, second=0, microsecond=0)
    if granularity == "week":
        return day - timedelta(days=day.weekday())
    if granularity == "month":
        return day.replace(day=1)
    return day


def bucket_dates(start, end, granularity):
    first = bucket_start(start, granularity)
    last = bucket_start(end - timedelta(microseconds=1), granularity)
    if granularity == "month":
        index = (first.year - 1) * 12 + first.month - 1
        count = (last.year - first.year) * 12 + last.month - first.month + 1
    else:
        stride = 7 if granularity == "week" else 1
        count = (last - first).days // stride + 1
    if count > MAX_BUCKETS:
        raise ValueError(f"funnel date range exceeds {MAX_BUCKETS} {granularity} buckets")
    if granularity == "month":
        return [datetime(month // 12 + 1, month % 12 + 1, 1) for month in range(index, index + count)]
    return [first + timedelta(days=offset * stride) for offset in range(count)]


def progress_sql(events, definition, parameters):
    steps = definition["steps"]
    step_values = []
    for number, step in enumerate(steps, 1):
        step_values.append(f"({number}, $event_{number}, cast($path_{number} as varchar), cast($value_{number} as varchar))")
        parameters.update({
            f"event_{number}": step["event"],
            f"path_{number}": pointer(step.get("property_key")),
            f"value_{number}": step.get("property_value"),
        })
    stages = []
    for number in range(2, len(steps) + 1):
        # The next matching event is sufficient for ordered subsequence matching.
        # ASOF avoids constructing all pairings between events of a prolific person.
        stages.append(f"""
        progress_{number} as (
            select prior.*, case when hit.event_time <= prior.deadline then hit.evidence end as step_{number}
            from progress_{number - 1} prior
            asof left join (select * from matches where step = {number}) hit
              on prior.identity_kind = hit.identity_kind and prior.identity_id = hit.identity_id
              and prior.step_{number - 1}.ordinal < hit.event_order
        )""")
    parameters["breakdown_path"] = pointer(definition.get("breakdown_property"))
    return f"""
        with definitions(step, event_name, property_path, property_value) as (values {', '.join(step_values)}),
        scoped as (
            select *, nullif(resolved_person_id, '') is not null as identity_kind,
                coalesce(nullif(resolved_person_id, ''), distinct_id) as funnel_identity,
                coalesce(nullif(distinct_id, ''), nullif(canonical_distinct_id, '')) as funnel_actor,
                coalesce(uuid, sha256(cast(to_json(struct_pack(
                    actor := distinct_id, name := event_type, session := session_id,
                    received := created_at, properties := properties
                )) as varchar))) as event_key
            from ({events})
            where team_id is not distinct from $team and is_capture_event
              and event_type in (select event_name from definitions)
              and event_time >= $start_at and event_time <= $observed_to
              and (nullif(resolved_person_id, '') is not null or nullif(distinct_id, '') is not null)
        ), ordered as (
            select *, row_number() over (
                partition by identity_kind, funnel_identity order by event_time, uuid nulls last, event_key
            ) as event_order from scoped
        ), matches as materialized (
            select d.step, e.identity_kind, e.funnel_identity as identity_id, e.event_time, e.event_order,
                json_extract_string(e.properties, cast($breakdown_path as varchar)) as breakdown_value,
                struct_pack(ordinal := e.event_order, occurred_at := e.event_time, distinct_id := e.funnel_actor,
                            session_id := nullif(e.session_id, ''), event := e.event_type) as evidence
            from ordered e join definitions d on e.event_type = d.event_name
              and (d.property_path is null or json_extract_string(e.properties, d.property_path) = d.property_value)
        ), progress_1 as (
            select identity_kind, identity_id, event_time + $window_hours * interval '1 hour' as deadline,
                coalesce(event_time <= $mature_through, false) as mature, evidence as step_1,
                date_trunc('{definition["granularity"]}', event_time) as bucket,
                case when breakdown_value is null then 'missing' else sha256(breakdown_value) end as breakdown_key,
                case when breakdown_value is null then '(missing)' when breakdown_value = '' then '(empty value)'
                    when length(breakdown_value) > 200 then left(breakdown_value, 200) || '…' else breakdown_value end as breakdown_label
            from matches where step = 1 and event_time < $end_at
            qualify row_number() over (partition by identity_kind, identity_id order by event_order) = 1
        ), {', '.join(stages)},
        progress as (select * from progress_{len(steps)})
    """


def counts(reached, pending):
    entered, converted = reached[0], reached[-1]
    return dict(entered=entered, converted=converted, pending=pending,
                conversion_rate=converted / entered if entered else None)


def step_counts(steps, reached):
    return [dict(step=index, event=step["event"], reached=people,
                 dropped=reached[index - 2] - people if index > 1 else 0)
            for index, (step, people) in enumerate(zip(steps, reached, strict=True), 1)]


def summarize(con, sql, parameters, definition, buckets, response):
    steps = definition["steps"]
    step_total = len(steps)
    counts_sql = ", ".join(f"count(step_{number}) filter (where mature)" for number in range(1, step_total + 1))
    event_times = ", ".join(f"step_{number}.occurred_at" for number in range(step_total, 0, -1))
    breakdown = bool(definition.get("breakdown_property"))
    scope = "grouping_id(bucket, breakdown_key)" if breakdown else "grouping_id(bucket) * 2 + 1"
    key = "breakdown_key" if breakdown else "null"
    grouping_sets = "(), (bucket), (breakdown_key)" if breakdown else "(), (bucket)"
    rows = con.execute(f"""
        {sql}, grouped as (
            select {scope} as scope, bucket, {key} as breakdown_key,
                min(breakdown_label) as breakdown_label,
                count(*) filter (where not mature) as pending,
                count(*) as people,
                max(coalesce({event_times})) filter (where mature) as latest,
                [{counts_sql}] as reached
            from progress group by grouping sets ({grouping_sets})
        ), ranked as (
            select *, row_number() over (partition by scope order by people desc, breakdown_label, breakdown_key) as rank,
                count(*) over (partition by scope) as group_count
            from grouped
        )
        select scope, bucket, breakdown_key, breakdown_label, pending, latest, reached, group_count from ranked
        where scope <> 2 or rank <= {BREAKDOWN_LIMIT} order by scope, rank
    """, parameters).fetchall()
    series = {}
    response.update(breakdowns=[], breakdown_total=0)
    for scope, bucket, key, label, pending, latest, reached, group_count in rows:
        if scope == 1:
            series[bucket] = counts(reached, pending)
        elif scope == 2:
            response["breakdowns"].append(dict(value=key, label=label, **counts(reached, pending), steps=step_counts(steps, reached)))
            response["breakdown_total"] = group_count
        else:
            response.update(counts(reached, pending), steps=step_counts(steps, reached), latest_matching_at=utc(latest))
    empty = counts([0] * step_total, 0)
    response["series"] = [dict(bucket=bucket.date().isoformat(), **series.get(bucket, empty)) for bucket in buckets]
    return response


def selection_filters(definition, query, parameters):
    step = integer(query.get("step"), "contributor step", 1, len(definition["steps"]))
    cohort = query.get("cohort", "reached")
    if cohort not in ("reached", "dropped") or (cohort == "dropped" and step == 1):
        raise ValueError("invalid funnel contributor cohort")
    granularity = definition["granularity"]
    filters = ["mature"]
    evidence = step
    if cohort == "dropped":
        filters.append(f"step_{step} is null")
        evidence -= 1
    filters.append(f"step_{evidence} is not null")
    if query.get("bucket") is not None:
        bucket = utc_timestamp(query["bucket"])
        if bucket is None or bucket != bucket_start(bucket, granularity):
            raise ValueError("invalid funnel contributor bucket")
        parameters["bucket"] = bucket
        filters.append("bucket = $bucket")
    if query.get("breakdown_value") is not None:
        key = query["breakdown_value"]
        if not definition.get("breakdown_property") or not isinstance(key, str) or not re.fullmatch(r"missing|[a-f0-9]{64}", key):
            raise ValueError("invalid funnel contributor breakdown")
        parameters["breakdown_key"] = key
        filters.append("breakdown_key = $breakdown_key")
    return " and ".join(filters), evidence


def contributors(con, sql, parameters, definition, query, response):
    filters, evidence = selection_filters(definition, query, parameters)
    limit = integer(query.get("limit", 50), "contributor limit", 1, 100)
    offset = integer(query.get("offset", 0), "contributor offset", 0, 999_999_999_999)
    parameters.update(offset=offset, limit=limit)
    parameters["recording_paths"] = list(RECORDING_SESSION_PATHS)
    order = "entry_at desc, identity_kind, identity_id"
    rows = con.execute(f"""
        {sql}, selected as (
            select identity_id, identity_kind, step_1.occurred_at as entry_at, step_{evidence} as evidence
            from progress where {filters}
        ), totals as (select count(*) as total from selected),
        page as (select * from selected order by {order} limit $limit offset $offset),
        snapshot_keys as (
            select distinct_id, json_extract_string(properties, $recording_paths) as keys,
                json_type(properties, $recording_paths) as key_types
            from project_events where team_id is not distinct from $team
              and event in ('$snapshot', '$snapshot_items')
        ), recordings as (
            select coalesce(list_first(list_filter(keys, (key, index) ->
                key_types[index] = 'VARCHAR' and nullif(key, '') is not null)), distinct_id) as session_id
            from snapshot_keys
        )
        select totals.total, page.identity_id, page.evidence,
            exists(from recordings where session_id = page.evidence.session_id) as has_recording
        from totals left join page on true order by {order}
    """, parameters).fetchall()
    total = rows[0][0]
    people = []
    for _, identity, match, has_recording in rows:
        if match is None:
            continue
        session = match["session_id"]
        at = utc(match["occurred_at"])
        replay_url = "/replay?" + urlencode({"session_id": session, "event_at": at}) if has_recording else None
        people.append(dict(identity_id=identity, distinct_id=match["distinct_id"], session_id=session,
                           event=match["event"], created_at=at, replay_url=replay_url))
    next_offset = offset + len(people)
    return dict(response, contributors=people, offset=offset, next_offset=next_offset if next_offset < total else None,
                total=total)


def population_bounds(definition, query):
    start, end = utc_timestamp(query.get("date_from")), utc_timestamp(query.get("date_to"))
    if start is None or end is None or start >= end:
        raise ValueError("funnel requires date_from before date_to")
    buckets = bucket_dates(start, end, definition["granularity"])
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    as_of = utc_timestamp(query["as_of"]) if query.get("as_of") is not None else now
    if as_of is None:
        raise ValueError("funnel as_of requires an ISO timestamp")
    if as_of > now:
        raise ValueError("funnel as_of cannot be in the future")
    window = timedelta(hours=definition["window_hours"])
    mature_through = as_of - window if as_of - datetime.min >= window else None
    parameters = dict(team=query.get("team_id"), start_at=start, end_at=end, mature_through=mature_through,
                      observed_to=end + window if mature_through is not None and end < mature_through else as_of,
                      window_hours=definition["window_hours"])
    return parameters, buckets, as_of


def cohort_members(events, source, team):
    if not isinstance(source, dict) or not isinstance(source.get("as_of"), str):
        raise ValueError("A saved cohort requires a fixed observation time")
    definition = validate_definition(source.get("definition"))
    parameters, _, _ = population_bounds(definition, {**source, "team_id": team})
    filters, evidence = selection_filters(definition, source, parameters)
    progress = progress_sql(events, definition, parameters)
    return f"{progress} select identity_kind, identity_id, step_{evidence} as evidence from progress where {filters}", parameters


def cohort_recordings(con, events, source, query):
    members, parameters = cohort_members(events, source, query.get("team_id"))
    limit = integer(query.get("limit", 50), "recording page size", 1, 100)
    before = utc_timestamp(query.get("before_time"))
    after_session = query.get("after_session")
    if (before is None) != (after_session is None) or (after_session is not None and not isinstance(after_session, str)):
        raise ValueError("Invalid recording cursor")
    # Include recordings from any session belonging to a member, even when a
    # legacy snapshot carried the session ID in place of the distinct ID.
    rows = con.execute(f"""
        with members as materialized ({members}), observations as (
            select e.*, nullif(resolved_person_id, '') is not null as identity_kind,
                   coalesce(nullif(resolved_person_id, ''), distinct_id) as member_identity
            from ({events}) e where team_id is not distinct from $team
        ), owned_sessions as (
            select distinct session_id from observations o join members m
              on o.identity_kind = m.identity_kind and o.member_identity = m.identity_id
            where is_capture_event and nullif(session_id, '') is not null
        ), snapshots as (
            select identity_kind, member_identity, event_time,
                json_extract_string(properties, $recording_paths) as keys,
                json_type(properties, $recording_paths) as types,
                coalesce(list_first(list_filter(keys, (key, i) ->
                    types[i] = 'VARCHAR' and nullif(key, '') is not null)), distinct_id) as recording
            from observations where event_type in ('$snapshot', '$snapshot_items') and event_time is not null
        ), anchors as (
          select evidence.session_id as session_id, min(evidence.occurred_at) as event_at
          from members where evidence.session_id is not null group by evidence.session_id
        )
        select recording, min(event_time) as started_at, min(anchors.event_at) as event_at
        from snapshots s left join anchors on anchors.session_id = s.recording
        where nullif(recording, '') is not null and
          (exists (from owned_sessions o where o.session_id = s.recording) or
           exists (from members m where m.identity_kind = s.identity_kind and m.identity_id = s.member_identity))
        group by recording
        having cast($before_time as timestamp) is null or started_at < $before_time or
               (started_at = $before_time and recording > $after_session)
        order by started_at desc, recording limit $limit
    """, {**parameters, "recording_paths": list(RECORDING_SESSION_PATHS), "limit": limit + 1,
          "before_time": before, "after_session": after_session}).fetchall()
    cursor = {"before_time": utc(rows[limit - 1][1]), "after_session": rows[limit - 1][0]} if len(rows) > limit else None
    return {"recordings": [dict(session_id=session, started_at=utc(at), event_at=utc(anchor)) for session, at, anchor in rows[:limit]],
            "next_cursor": cursor}


def run(runner, query):
    panel = query.get("panel", "summary")
    if panel == "cohort_recordings":
        return cohort_recordings(runner.layer.adapter.raw_connection, runner.base_sql["events"], query["source"], query)
    definition = validate_definition(query.get("definition"))
    if panel == "validate" and "date_from" not in query and "date_to" not in query:
        return {"definition": definition}
    if panel not in ("summary", "saved_result", "contributors", "validate", "validate_cohort"):
        raise ValueError("unknown funnel panel")
    parameters, buckets, as_of = population_bounds(definition, query)
    if panel == "validate_cohort":
        selection_filters(definition, query, parameters)
        if not isinstance(query.get("as_of"), str):
            raise ValueError("A saved cohort requires a fixed observation time")
    if panel in ("validate", "validate_cohort"):
        return {"definition": definition}
    response = dict(operation="product_funnel", period=dict(date_from=utc(parameters["start_at"]), date_to=utc(parameters["end_at"])),
                    as_of=utc(as_of), window_hours=definition["window_hours"], granularity=definition["granularity"],
                    breakdown_property=definition.get("breakdown_property"))
    sql = progress_sql(runner.base_sql["events"], definition, parameters)
    con = runner.layer.adapter.raw_connection
    if panel == "contributors":
        return contributors(con, sql, parameters, definition, query, response)
    return summarize(con, sql, parameters, definition, buckets, response)
