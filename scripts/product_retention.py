"""Person-level retention from first-observed starts and exact UTC return periods."""

from __future__ import annotations

import re
from datetime import date, datetime, time, timedelta, timezone

from product_analytics_sidemantic import property_expression, utc_timestamp


MAX_HORIZON = 30
MAX_COHORTS = {"day": 366, "week": 104}
SEGMENT_LIMIT = 8
PAGE_SIZE = 50
GROUP_ID = re.compile(r"all|missing|other|[0-9a-f]{64}")

# Session lookup also recognizes older imported recording envelopes.
REPLAY_SESSION_PATHS = (
    "/session_id", "/sessionId", "/$session_id", "/recording_id", "/session_recording_id",
    "/data/session_id", "/data/sessionId", "/data/$session_id",
    "/data/metadata/session_id", "/data/metadata/sessionId", "/data/metadata/$session_id",
)
REPLAY_SESSION = "coalesce(" + ", ".join(
    f"nullif(json_extract_string(properties, '{path}'), '')" for path in REPLAY_SESSION_PATHS
) + ", distinct_id)"


def validate_definition(value):
    fields = {"start_event", "return_event", "period", "horizon", "segment_property", "cohort_id"}
    if not isinstance(value, dict) or value.keys() - fields:
        raise ValueError("Invalid retention definition")
    definition = {}
    for key, label in (("start_event", "Start event"), ("return_event", "Return event")):
        definition[key] = text_value(value.get(key), label)
    if value.get("period") not in ("day", "week"):
        raise ValueError("Choose daily or weekly retention")
    definition["period"] = value["period"]
    horizon = value.get("horizon")
    if type(horizon) is not int or not 1 <= horizon <= MAX_HORIZON:
        raise ValueError(f"Retention horizon must be between 1 and {MAX_HORIZON} periods")
    definition["horizon"] = horizon
    if "segment_property" in value:
        definition["segment_property"] = text_value(value["segment_property"], "Start event property")
    if "cohort_id" in value:
        definition["cohort_id"] = text_value(value["cohort_id"], "Saved cohort")
    return definition


def text_value(value, label):
    if not isinstance(value, str) or not value.strip() or len(value) > 256 or "\x00" in value:
        raise ValueError(f"{label} must contain 1 to 256 characters")
    return value.strip()


def iso(stamp):
    return stamp.replace(tzinfo=timezone.utc).isoformat() if stamp is not None else None


def utc_now():
    return datetime.now(timezone.utc).replace(tzinfo=None)


def timestamp(value, label):
    try:
        if isinstance(value, str) and (parsed := utc_timestamp(value)) is not None:
            return parsed
    except (ValueError, OverflowError):
        pass
    raise ValueError(f"{label} must be an ISO timestamp")


def calendar_period(day, step):
    return day - timedelta(days=day.weekday()) if step == 7 else day


def mature(cohort, period, step, as_of):
    return cohort.toordinal() + (period + 1) * step <= as_of.date().toordinal()


def run(runner, query):
    definition = validate_definition(query.get("definition"))
    panel = query.get("panel", "summary")
    if panel not in ("summary", "contributors", "saved_result", "validate"):
        raise ValueError("Unknown retention panel")
    if panel == "validate" and "date_from" not in query and "date_to" not in query:
        return {"definition": definition}

    start = timestamp(query.get("date_from"), "date_from")
    end = timestamp(query.get("date_to"), "date_to")
    if start >= end:
        raise ValueError("date_from must be before date_to")
    period = definition["period"]
    step = 1 if period == "day" else 7
    first = calendar_period(start.date(), step)
    last = calendar_period((end - timedelta(microseconds=1)).date(), step)
    cohort_count = (last - first).days // step + 1
    if cohort_count > MAX_COHORTS[period]:
        raise ValueError(f"Retention can display at most {MAX_COHORTS[period]} {period} cohorts")
    if panel == "validate":
        return {"definition": definition}

    now = utc_now()
    as_of = timestamp(query["as_of"], "as_of") if query.get("as_of") is not None else now
    if as_of > now:
        raise ValueError("as_of cannot be in the future")
    cohort_to = min(end, as_of)
    followup_to = as_of
    if cohort_to > start:
        last_observed = calendar_period((cohort_to - timedelta(microseconds=1)).date(), step)
        days_through_horizon = (definition["horizon"] + 1) * step
        if (as_of.date() - last_observed).days >= days_through_horizon:
            followup_to = datetime.combine(last_observed + timedelta(days=days_through_horizon), time.min)

    parameters = {
        "start_event": definition["start_event"],
        "return_event": definition["return_event"],
        "cohort_from": start,
        "cohort_to": cohort_to,
        "followup_to": followup_to,
        "horizon": definition["horizon"],
        "period": period,
        "step": step,
        "as_of": as_of,
        "team_id": query.get("team_id"),
    }
    con = runner.layer.adapter.raw_connection
    events = runner.base_sql["events"]
    if "cohort_id" in definition:
        from product_funnels import cohort_members
        members, membership_params = cohort_members(events, query.get("cohort_source"), parameters["team_id"])
        parameters.update(membership_params)
        events = f"""
            select e.* from ({events}) e semi join ({members}) m
              on (nullif(e.resolved_person_id, '') is not null) = m.identity_kind
             and coalesce(nullif(e.resolved_person_id, ''), e.distinct_id) = m.identity_id
        """
    ctes = retention_ctes(events, definition.get("segment_property"))
    if panel == "contributors":
        return contributors(con, ctes, parameters, query, first, last, bool(definition.get("segment_property")))
    groups, latest = summary(con, ctes, parameters, first, cohort_count)
    return {
        "kind": "retention",
        "definition": definition,
        "period": {"date_from": iso(start), "date_to": iso(end)},
        "as_of": iso(as_of),
        "latest_matching_at": iso(latest),
        "groups": groups,
    }


def retention_ctes(events, segment_property):
    segment = "null::varchar"
    if segment_property:
        property_sql = property_expression(segment_property)
        property_type = property_sql.replace("json_extract_string(", "json_type(", 1)
        segment = f"""case when event_type = $start_event and
            {property_type} not in ('NULL','ARRAY','OBJECT') then {property_sql} end"""
    group_id = """case when entries.segment is null then 'missing'
        when top_segments.segment is null then 'other' else sha256(entries.segment) end"""
    group_label = """case when entries.segment is null then 'Missing property'
        when top_segments.segment is null then 'Other values' when entries.segment = '' then 'Empty string'
        when length(entries.segment) > 256 then left(entries.segment, 255) || '…' else entries.segment end"""
    return f"""
        with observed as materialized (
            select uuid, event_type, event_time, nullif(resolved_person_id, '') is not null as is_resolved,
                coalesce(nullif(resolved_person_id, ''), nullif(distinct_id, '')) as retention_identity,
                distinct_id, session_id, {segment} as segment
            from ({events}) as events
            where team_id is not distinct from cast($team_id as bigint)
              and is_capture_event and retention_identity is not null
              and ((event_type = $start_event and event_time < $cohort_to)
                or (event_type = $return_event and event_time >= $cohort_from and event_time < $followup_to))
        ), first_starts as (
            select is_resolved, retention_identity, distinct_id as start_distinct_id, session_id as start_session_id,
                event_time as started_at, cast(date_trunc($period, event_time) as date) as cohort_date, segment
            from observed
            where event_type = $start_event and event_time < $cohort_to
            qualify row_number() over (
                partition by is_resolved, retention_identity order by event_time, uuid, distinct_id, session_id, segment
            ) = 1
        ), entries as materialized (
            select * from first_starts where started_at >= $cohort_from
        ), top_segments as (
            select segment from entries where segment is not null
            group by segment order by count(*) desc, segment limit {SEGMENT_LIMIT}
        ), grouped as (
            select entries.*,
                {group_id if segment_property else "null::varchar"} as group_id,
                {group_label if segment_property else "null::varchar"} as group_label
            from entries
            {"left join top_segments on entries.segment = top_segments.segment" if segment_property else ""}
        ), returned as (
            select grouped.*, observed.distinct_id as return_distinct_id,
                observed.session_id as return_session_id, observed.event_time as returned_at,
                date_diff($period, cohort_date, cast(date_trunc($period, observed.event_time) as date)) as period_index
            from grouped join observed using (is_resolved, retention_identity)
            where observed.event_type = $return_event and observed.event_time > started_at
              and observed.event_time < $followup_to and period_index between 0 and $horizon
              and cohort_date + (period_index + 1) * $step * interval 1 day <= $as_of
            qualify row_number() over (
                partition by is_resolved, retention_identity, period_index
                order by observed.event_time, observed.uuid, observed.distinct_id, observed.session_id
            ) = 1
        )
    """


def summary(con, ctes, parameters, first, cohort_count):
    rows = []
    if parameters["cohort_to"] > parameters["cohort_from"]:
        rows = con.execute(
            ctes + """
            , sizes as (
                select case when grouping_group then group_id else 'all' end as id, coalesce(max(group_label)
                    filter (where grouping_group), 'All people') as label, cohort_date,
                    count(*) as size, max(started_at) as latest_start
                from (select *, false as grouping_group from grouped
                      union all select *, true as grouping_group from grouped where group_id is not null)
                group by id, cohort_date
            ), returns as (
                select id, cohort_date, period_index, count(*) as retained, max(returned_at) as latest_return
                from (select 'all' as id, * from returned
                      union all select group_id as id, * from returned where group_id is not null)
                group by id, cohort_date, period_index
            )
            select id, label, cohort_date, size, latest_start, period_index, retained, latest_return
            from sizes left join returns using (id, cohort_date)
            order by cohort_date, id, period_index
            """,
            parameters,
        ).fetchall()

    groups = {"all": {"id": "all", "label": "All people"}}
    cohort_sizes, counts = {}, {}
    latest = None
    for key, label, day, size, latest_start, period, returned, latest_return in rows:
        groups.setdefault(key, {"id": key, "label": label})
        cohort_sizes[key, day] = size
        counts[key, day, period] = returned
        latest = max(stamp for stamp in (latest, latest_start, latest_return) if stamp is not None)

    horizon, step, as_of = parameters["horizon"], parameters["step"], parameters["as_of"]
    for key, group in groups.items():
        curve = [[0, 0] for _ in range(horizon + 1)]
        cohorts = []
        for index in range(cohort_count):
            day = first + timedelta(days=index * step)
            size = cohort_sizes.get((key, day), 0)
            cells = []
            for period in range(horizon + 1):
                complete = mature(day, period, step, as_of)
                retained = counts.get((key, day, period), 0) if complete else None
                eligible = size if complete else 0
                if complete:
                    curve[period][0] += retained
                    curve[period][1] += eligible
                cells.append({"mature": complete, **point(period, retained, eligible)})
            cohorts.append({"date": day.isoformat(), "size": size, "cells": cells})
        group["cohort_size"] = sum(cohort["size"] for cohort in cohorts)
        group["cohorts"] = cohorts
        group["curve"] = [point(period, *totals) for period, totals in enumerate(curve)]
    return sorted(groups.values(), key=lambda group: (
        group["id"] != "all", group["id"] in ("missing", "other"),
        -group["cohort_size"], group["label"], group["id"],
    )), latest


def point(period, retained, eligible):
    return {
        "period": period, "retained": retained, "eligible": eligible,
        "rate": retained / eligible if eligible else None,
    }


def contributors(con, ctes, parameters, query, first, last, segmented):
    cohort_date = query.get("cohort_date")
    try:
        day = date.fromisoformat(cohort_date)
    except (TypeError, ValueError):
        raise ValueError("Choose a retention cohort date") from None
    step = parameters["step"]
    if day.isoformat() != cohort_date or not first <= day <= last or (day - first).days % step:
        raise ValueError("Cohort date is outside the retention range")
    period = integer(query.get("period_index"), "Return period", parameters["horizon"])
    offset = integer(query.get("offset", 0), "Contributor offset", 2**31 - 1)
    group = query.get("group_id", "all")
    if not isinstance(group, str) or not GROUP_ID.fullmatch(group) or (not segmented and group != "all"):
        raise ValueError("Invalid retention segment")
    if not mature(day, period, step, parameters["as_of"]) or parameters["cohort_to"] <= parameters["cohort_from"]:
        return {"contributors": [], "has_more": False}
    rows = con.execute(
        ctes + f"""
        select retention_identity, start_distinct_id, nullif(start_session_id, ''), started_at,
            return_distinct_id, nullif(return_session_id, ''), returned_at
        from returned
        where cohort_date = $cohort_date and period_index = $period_index
          and ($group_id = 'all' or group_id = $group_id)
        order by returned_at, retention_identity, is_resolved
        limit {PAGE_SIZE + 1} offset $offset
        """,
        {**parameters, "cohort_date": day, "period_index": period, "group_id": group, "offset": offset},
    ).fetchall()
    sessions = sorted({session for row in rows[:PAGE_SIZE] for session in (row[2], row[5]) if session})
    recordings = set()
    if sessions:
        recordings = {row[0] for row in con.execute(
            f"""
            select distinct {REPLAY_SESSION} as session_id from project_events
            where team_id is not distinct from cast(? as bigint)
              and event in ('$snapshot', '$snapshot_items')
              and session_id = any(?)
            """,
            [parameters["team_id"], sessions],
        ).fetchall()}

    def occurrence(actor, session, stamp, event):
        return {"distinct_id": actor, "session_id": session, "created_at": iso(stamp), "event": event,
                "has_replay": session in recordings}

    return {
        "contributors": [
            {
                "identity_id": identity,
                "start": occurrence(start_actor, start_session, started_at, parameters["start_event"]),
                "return": occurrence(return_actor, return_session, returned_at, parameters["return_event"]),
            }
            for identity, start_actor, start_session, started_at, return_actor, return_session, returned_at
            in rows[:PAGE_SIZE]
        ],
        "has_more": len(rows) > PAGE_SIZE,
    }


def integer(value, label, maximum):
    if isinstance(value, str) and len(value) <= 10 and re.fullmatch(r"[0-9]+", value):
        value = int(value)
    if type(value) is not int or not 0 <= value <= maximum:
        raise ValueError(f"{label} is out of range")
    return value
