"""Immutable deployment markers and event-time release comparisons."""

from contextlib import closing
from datetime import datetime, timedelta, timezone
import os
from pathlib import Path
import sqlite3


def instant(value):
    return datetime.fromisoformat(value.replace("Z", "+00:00")).astimezone(timezone.utc)


def iso(value):
    return value.replace(tzinfo=timezone.utc).isoformat(timespec="microseconds")


def deployment(row):
    return dict(id=row[0], label=row[1], at=row[2], kind="deploy", flags=[])


def query_releases(con, models, query):
    project = query["api_key"]
    if not project:
        raise ValueError("Release queries require a project")
    view = query["view"]
    at = query.get("at")
    if view != "impact" or not at:
        path = Path(os.environ.get("HOGFLARE_RELEASES_DATABASE", ".hogflare/releases.sqlite3"))
        path.parent.mkdir(parents=True, exist_ok=True)
        with closing(sqlite3.connect(path)) as db, db:
            db.execute("""create table if not exists deployments (
                project text not null, id text not null, label text not null, at text not null,
                primary key(project, id))""")
            db.execute("create index if not exists deployments_at on deployments(project, at desc, id)")
            if view == "list":
                rows = db.execute(
                    """select id, label, at from deployments
                    where project=? and at>=? and at<? order by at desc, id desc limit 101""",
                    (project, iso(instant(query["start"])), iso(instant(query["end"]))),
                )
                return {"markers": [deployment(row) for row in rows]}
            if view == "create":
                when = instant(at) if at else datetime.now(timezone.utc)
                db.execute(
                    """insert into deployments (project,id,label,at) values (?,?,?,?)
                    on conflict(project,id) do nothing""",
                    (project, query["id"], query["label"], iso(when)),
                )
            row = db.execute(
                "select id,label,at from deployments where project=? and id=?", (project, query["id"])
            ).fetchone()
            if view == "create":
                if row[1] != query["label"] or (at and row[2] != iso(instant(at))):
                    return {"conflict": True}
                return deployment(row)
            if view != "impact":
                raise ValueError("Unknown release operation")
            if not row:
                return None
            at = row[2]
    return measure(con, models, instant(at), query)


def measure(con, models, anchor, query):
    hours = int(query["hours"])
    if not 1 <= hours <= 168:
        raise ValueError("Unsupported release window")
    requested = timedelta(hours=hours)
    elapsed = max(timedelta(), datetime.now(timezone.utc) - anchor)
    span = min(requested, elapsed)
    start, end = anchor - span, anchor + span
    conversion, flag = query.get("conversion_event") or None, query.get("flag") or None
    team = query.get("team_id")
    # A real session ID qualifies once per side, even across multiple captures.
    scoped_events = f"""
        select *, case when event_time < ? then 'before' else 'after' end as period
        from ({models["events"]}) where event_time >= ? and event_time < ?
          and team_id is not distinct from ? and is_capture_event
    """
    events = f"select * from ({scoped_events}) where nullif(session_id,'') is not null"
    bounds = [anchor, start, end, team]
    periods = {key: dict(eligible=0, converted=0 if conversion else None) for key in ("before", "after")}
    for period, eligible, converted in con.execute(
        f"""
        select period, count(distinct session_id), count(distinct session_id) filter (where event_type=?)
        from ({events}) group by period
    """,
        [conversion, *bounds],
    ).fetchall():
        periods[period] = dict(eligible=eligible, converted=converted if conversion else None)
    exposures = []
    if flag:
        rows = con.execute(
            f"""
            with observed as ({scoped_events}), calls as (
                select period, session_id, identity_id, event_time as called_at, uuid,
                    json_extract_string(properties, '$.$feature_flag_response') as variant
                from observed where event_type='$feature_flag_called'
                  and json_extract_string(properties, '$.$feature_flag')=?
                  and json_type(properties, '$.$feature_flag_response') in ('BOOLEAN','VARCHAR')
            ), session_calls as (
                select * from calls where nullif(session_id,'') is not null
                qualify row_number() over (partition by period,session_id order by called_at,uuid)=1
            ), person_calls as (
                select * from calls where nullif(identity_id,'') is not null
                qualify row_number() over (partition by period,identity_id order by called_at,uuid)=1
            ), people as (
                select period, variant, count(*) as exposed_people from person_calls group by period, variant
            ), sessions as (
                select calls.period, variant, count(distinct calls.session_id) as eligible,
                    count(distinct calls.session_id) filter (where e.event_type=? and e.event_time>=called_at) as converted
                from session_calls calls join observed e using (period, session_id) group by calls.period, variant
            )
            select period, variant, coalesce(exposed_people,0), coalesce(eligible,0), coalesce(converted,0)
            from people full join sessions using (period, variant) order by period, variant
        """,
            [*bounds, flag, conversion],
        ).fetchall()
        exposures = [
            dict(
                period=p,
                variant=v,
                exposed_people=people,
                eligible=n,
                converted=k if conversion else None,
            )
            for p, v, people, n, k in rows
        ]
    sessions = con.execute(
        f"""
        select session_id, min(event_time) as seen_at from ({events}) where period='after'
        group by session_id order by seen_at desc, session_id limit 20
    """,
        bounds,
    ).fetchall()
    issues = con.execute(
        f"""
        select issue_fingerprint, exception_type, first_seen_at, count(*) over ()
        from ({models["error_issues"]}) where team_id is not distinct from ?
          and first_seen_at>=? and first_seen_at<? order by first_seen_at, issue_fingerprint limit 20
    """,
        [team, anchor, end],
    ).fetchall()
    return dict(
        start=iso(start),
        at=iso(anchor),
        end=iso(end),
        partial=span < requested,
        conversion_event=conversion,
        flag=flag,
        periods=periods,
        exposures=exposures,
        sessions=[dict(id=s, at=iso(t)) for s, t in sessions],
        new_issue_count=issues[0][3] if issues else 0,
        issues=[dict(fingerprint=f, label=label, at=iso(t)) for f, label, t, _ in issues],
    )
