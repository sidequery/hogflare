"""Person-level experiment outcomes from standard SDK exposure events."""

from datetime import datetime, timedelta, timezone
from math import erfc, exp, lgamma, log, sqrt
from statistics import NormalDist


def instant(value):
    return datetime.fromisoformat(value).astimezone(timezone.utc).replace(tzinfo=None)


def utc_iso(value):
    return value.replace(tzinfo=timezone.utc).isoformat()


def wilson(hits, total, z):
    rate = hits / total
    z2 = z * z
    denominator = 1 + z2 / total
    center = (rate + z2 / (2 * total)) / denominator
    radius = z * sqrt(rate * (1 - rate) / total + z2 / (4 * total**2)) / denominator
    return max(0, center - radius), min(1, center + radius)


def comparison(arm, control, metric, z, show_interval):
    if not arm["mature"] or not control["mature"]:
        return None
    a, c = arm[metric] / arm["mature"], control[metric] / control["mature"]
    delta = a - c
    interval = None
    if show_interval:
        # Newcombe's hybrid score interval for the difference of proportions.
        al, ah = wilson(arm[metric], arm["mature"], z)
        cl, ch = wilson(control[metric], control["mature"], z)
        interval = [
            max(-1, delta - sqrt((a - al) ** 2 + (ch - c) ** 2)),
            min(1, delta + sqrt((ah - a) ** 2 + (c - cl) ** 2)),
        ]
    return {"absolute_lift": delta, "relative_lift": delta / c if c else None, "interval": interval}


def sample_ratio(arms):
    population = sum(arm["exposed"] for arm in arms)
    expected = [population * arm["basis_points"] / 10_000 for arm in arms]
    if min(expected) < 5:
        return {"status": "insufficient", "p_value": None}
    statistic = sum((arm["exposed"] - e) ** 2 / e for arm, e in zip(arms, expected))
    # Pearson chi-square survival probability for integer degrees of freedom.
    degrees = len(arms) - 1
    half = statistic / 2
    base = 1 if degrees % 2 else 2
    p = erfc(sqrt(half)) if base == 1 else exp(-half)
    if half:
        for df in range(base, degrees, 2):
            shape = df / 2
            p += exp(shape * log(half) - half - lgamma(shape + 1))
    p = min(p, 1)
    return {"status": "mismatch" if p < 0.01 else "pass", "p_value": p}


def query_experiment(con, events_sql, query):
    definition = query["definition"]
    allocation = definition["allocation"]
    variants = [arm["variant"] for arm in allocation]
    control = definition["control"]
    window_hours = definition["window_hours"]
    version = query["exposure_version"]
    if (
        not 2 <= len(variants) <= 8
        or len(set(variants)) != len(variants)
        or control not in variants
        or sum(arm["basis_points"] for arm in allocation) != 10_000
        or any(arm["basis_points"] <= 0 for arm in allocation)
        or not 1 <= window_hours <= 720
        or not isinstance(version, int)
    ):
        raise ValueError("Invalid experiment definition")
    started = instant(query["started_at"])
    stopped = instant(query["stopped_at"]) if query.get("stopped_at") else None
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    window = timedelta(hours=window_hours)
    as_of = min(now, stopped + window) if stopped else now
    enrollment_end = min(as_of, stopped) if stopped else as_of
    primary = definition["conversion_event"]
    guardrail = definition["guardrail_event"]
    rows = con.execute(
        f"""
        with parameters as (
            select ? as started, ? as as_of, ? as enrollment_end, ? as window_hours,
                ? as team, ? as flag, ? as variants, ? as version, ? as primary_event, ? as guardrail
        ), observed as materialized (
            select event_time, event_type, uuid, properties,
                case when nullif(identity_id, '') is not null then
                    case when resolved_person_id is null then 'actor:' else 'person:' end
                    || identity_id end as person
            from ({events_sql}), parameters p
            where team_id is not distinct from p.team and is_capture_event
                and event_time >= p.started and event_time <= p.as_of
                and event_type in ('$feature_flag_called', p.primary_event, p.guardrail)
        ), calls as (
            select event_time, person, uuid,
                json_extract_string(properties, '$.$feature_flag_response') as variant,
                json_extract_string(properties, '$.$feature_flag_version') as version_text,
                try_cast(json_extract_string(properties, '$.$feature_flag_version') as bigint) as flag_version,
                try_cast(json_extract_string(properties, '$.$feature_flag_evaluated_at') as bigint) as evaluated_ms,
                coalesce(try_cast(json_extract_string(properties, '$.$used_bootstrap_value') as boolean), false)
                    or json_extract_string(properties, '$.$feature_flag_original_response') is not null
                    as unverified_assignment
            from observed, parameters p where event_type = '$feature_flag_called'
                and json_extract_string(properties, '$.$feature_flag') = p.flag
                and json_type(properties, '$.$feature_flag_response') = 'VARCHAR'
        ), enroll_calls as (
            select *, list_contains(p.variants, variant) as known,
                (version_text is not null and flag_version is distinct from p.version)
                    or coalesce(evaluated_ms < floor(epoch_ms(p.started)), false)
                    or unverified_assignment as stale
            from calls, parameters p where event_time < p.enrollment_end
        ), diagnostics as (
            select
                count(*) filter (where stale) as stale_calls,
                count(*) filter (where not stale and not known) as unknown_calls,
                count(*) filter (where not stale and known and person is null) as unattributed_calls
            from enroll_calls
        ), enrolled as (
            select person, variant, event_time as first_at,
                event_time + p.window_hours * interval '1 hour' as due_at,
                version_text is null as unversioned
            from enroll_calls, parameters p
            where person is not null and known and not stale
            qualify row_number() over (
                partition by person order by event_time, uuid, variant, unversioned
            ) = 1
        ), mixed as (
            select distinct e.person
            from enrolled e join calls c on c.person = e.person
                and c.event_time >= e.first_at and c.event_time <= e.due_at
                and c.variant <> e.variant
        ), outcome_events as (
            select person, event_time, event_type = p.primary_event as converted,
                event_type = p.guardrail as had_guardrail
            from observed cross join parameters p
            where event_type in (p.primary_event, p.guardrail)
        ), outcomes as (
            select e.person,
                count(*) filter (where o.converted) > 0 as converted,
                count(*) filter (where o.had_guardrail) > 0 as had_guardrail
            from enrolled e cross join parameters p
            left join outcome_events o on o.person = e.person
                and o.event_time > e.first_at and o.event_time <= e.due_at
            where e.due_at <= p.as_of
            group by e.person
        ), counts as (
            select e.variant, count(*) as exposed, count(o.person) as mature,
                count(*) filter (where o.converted) as converted,
                count(*) filter (where o.had_guardrail) as guardrail,
                count(m.person) as mixed,
                count(*) filter (where e.unversioned) as unversioned
            from enrolled e left join mixed m using (person) left join outcomes o using (person)
            group by e.variant
        )
        select v.variant, coalesce(exposed, 0), coalesce(mature, 0), coalesce(converted, 0),
            coalesce(guardrail, 0), coalesce(mixed, 0), coalesce(unversioned, 0),
            stale_calls, unknown_calls, unattributed_calls
        from unnest(?) as v(variant) cross join diagnostics left join counts using (variant)
        """,
        [started, as_of, enrollment_end, window_hours, query.get("team_id"),
         definition["flag"], variants, version, primary, guardrail, variants],
    ).fetchall()
    counts = {row[0]: row[1:7] for row in rows}
    stale, unknown, unattributed = rows[0][7:]
    arms = []
    for allocation_arm in allocation:
        item = dict(allocation_arm)
        item.update(zip(
            ("exposed", "mature", "converted", "guardrail", "mixed", "unversioned"),
            counts[item["variant"]],
        ))
        item["conversion_rate"] = item["converted"] / item["mature"] if item["mature"] else None
        item["guardrail_rate"] = item["guardrail"] / item["mature"] if item["mature"] else None
        arms.append(item)
    ratio = sample_ratio(arms)
    issues = []
    if not stopped or as_of < stopped + window:
        issues.append("followup_incomplete")
    if min(arm["mature"] for arm in arms) < 30:
        issues.append("insufficient_outcomes")
    if ratio["status"] != "pass":
        issues.append("sample_ratio_" + ratio["status"])
    if any(arm["mixed"] for arm in arms):
        issues.append("mixed_exposure")
    if any(arm["unversioned"] for arm in arms):
        issues.append("unversioned_exposure")
    if unknown or unattributed:
        issues.append("invalid_exposure")
    # Family-wise 95% coverage across both outcomes and all comparisons.
    z = NormalDist().inv_cdf(1 - 0.05 / (4 * (len(arms) - 1)))
    baseline = next(arm for arm in arms if arm["variant"] == control)
    for arm in arms:
        arm["conversion_comparison"] = (
            comparison(arm, baseline, "converted", z, not issues) if arm is not baseline else None
        )
        arm["guardrail_comparison"] = (
            comparison(arm, baseline, "guardrail", z, not issues) if arm is not baseline else None
        )
    return {
        "as_of": utc_iso(as_of),
        "arms": arms,
        "sample_ratio": ratio,
        "interpretation": issues,
        "excluded_stale_calls": stale,
        "unknown_variant_calls": unknown,
        "unattributed_calls": unattributed,
    }
