"""Saved analytics mode of import_posthog. Uses only the Python standard library."""

import argparse
import base64
import json
import os
import re
import sys
import uuid
from datetime import date, timedelta
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode, urljoin, urlsplit
from urllib.request import HTTPRedirectHandler, Request, build_opener


class Unsupported(ValueError):
    """A source definition cannot be expressed by the destination."""


class Conflict(ValueError):
    """The source ID already belongs to a different destination definition."""


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


def origin(value):
    url = urlsplit(value)
    loopback = url.hostname in {"localhost", "127.0.0.1", "::1"}
    if (not url.hostname or url.username is not None or url.password is not None
            or url.path not in {"", "/"} or url.query or url.fragment
            or not (url.scheme == "https" or (url.scheme == "http" and loopback))):
        raise ValueError("API host must be an HTTPS origin (loopback HTTP is also accepted)")
    return url._replace(path="").geturl()


def fetch(url, headers, body=None, expected=()):
    data = None if body is None else json.dumps(body).encode()
    request = Request(url, data=data, headers={**headers, "Content-Type": "application/json"})
    try:
        with build_opener(NoRedirect).open(request, timeout=30) as response:
            return response.status, json.load(response)
    except HTTPError as error:
        if error.code in expected:
            return error.code, None
        raise ValueError(f"{request.get_method()} {urlsplit(url).path} returned HTTP {error.code}") from None


def source_id(record):
    value = record.get("id")
    if type(value) is not int or value <= 0:
        raise ValueError("Source API returned an invalid numeric object ID")
    return value


def collection(base, headers, resource, query):
    endpoint = f"{base}/{resource}/"
    url = endpoint + "?" + urlencode(query)
    visited = set()
    while url:
        if url.split("?")[0] != endpoint or url in visited:
            raise ValueError(f"Unexpected or repeated pagination URL for {resource}")
        visited.add(url)
        _, page = fetch(url, headers)
        if not isinstance(page, dict) or not isinstance(page.get("results"), list):
            raise ValueError(f"Invalid {resource} collection")
        yield from page["results"]
        url = urljoin(url, page["next"]) if page.get("next") else None


def fields(obj, allowed, name):
    if not isinstance(obj, dict):
        raise Unsupported(f"Invalid {name}")
    allowed = set(allowed.split())
    unknown = sorted(key for key, value in obj.items() if key not in allowed and value is not None)
    if unknown:
        raise Unsupported(f"Unsupported {name} field(s): {', '.join(unknown)}")


def named(obj):
    name = obj.get("name") or obj.get("derived_name")
    if not isinstance(name, str) or not 1 <= len(name.strip()) <= 120:
        raise Unsupported("A destination name must contain 1–120 characters")
    return name.strip()


def trend_dates(value):
    fields(value, "date_from date_to explicitDate excludeIncompletePeriods", "date range")
    if value.get("explicitDate") or value.get("excludeIncompletePeriods"):
        raise Unsupported("Explicit instants and incomplete-period exclusions are unsupported")
    start = value.get("date_from") or "-7d"
    end = value.get("date_to")
    if isinstance(start, str) and re.fullmatch(r"-\d{1,3}d", start) and not end:
        days = int(start[1:-1])
        if days <= 366:
            return {"date_preset": f"utc_days_{days}"}
    if start == "all" and not end:
        return {"date_preset": "max"}
    try:
        if not all(isinstance(s, str) and re.fullmatch(r"\d{4}-\d{2}-\d{2}", s) for s in (start, end)):
            raise ValueError()
        start_day, end_day = date.fromisoformat(start), date.fromisoformat(end)
        if end_day < start_day:
            raise ValueError()
        return {"date_from": start_day.isoformat() + "T00:00:00Z",
                "date_to": (end_day + timedelta(days=1)).isoformat() + "T00:00:00Z"}
    except (ValueError, OverflowError):
        raise Unsupported("Unsupported date range") from None


def exact_property(groups):
    properties = []
    pending = list(groups)
    while pending:
        group = pending.pop()
        if isinstance(group, list):
            pending.extend(group)
        elif isinstance(group, dict) and "values" in group:
            fields(group, "type values", "property group")
            if group.get("type") != "AND" or not isinstance(group.get("values"), list):
                raise Unsupported("Only AND event-property filters are supported")
            pending.extend(group["values"])
        elif isinstance(group, dict):
            properties.append(group)
        else:
            raise Unsupported("Invalid property filters")
    if not properties:
        return {}
    if len(properties) != 1:
        raise Unsupported("Only one exact event-property filter is supported")
    prop = properties[0]
    fields(prop, "type operator key value", "property")
    value = prop.get("value")
    if isinstance(value, list) and len(value) == 1:
        value = value[0]
    if (prop.get("type") != "event" or prop.get("operator", "exact") != "exact"
            or not isinstance(prop.get("key"), str) or not prop["key"].strip()
            or not isinstance(value, str) or not value.strip()
            or prop["key"] != prop["key"].strip() or value != value.strip()
            or "\x00" in prop["key"] + value or len(prop["key"]) > 255 or len(value) > 1024):
        raise Unsupported("Only one exact, nonempty string event-property value is supported")
    return {"property_key": prop["key"], "property_value": value}


FUNNEL_NOTICE = ("Hogflare counts the first ordered attempt per person and excludes entrants until the whole "
                 "conversion window has elapsed. PostHog can credit a later attempt and include recent entrants.")
RETENTION_NOTICE = ("Hogflare measures returns after each person's first observed start, requires a later event "
                    "even in period zero, and includes only completed cells in its weighted curve. PostHog's "
                    "initial cohort column counts starters and its reporting window can truncate follow-up.")


def legacy_query(filters):
    kind = filters.get("insight")
    common = "insight date_from date_to filter_test_accounts properties"
    types = {"TRENDS": "TrendsQuery", "FUNNELS": "FunnelsQuery", "RETENTION": "RetentionQuery"}
    if kind not in types:
        raise Unsupported(f"Unsupported historical insight: {kind}")
    node = {"kind": types[kind], "properties": filters.get("properties"),
            "filterTestAccounts": filters.get("filter_test_accounts"),
            "dateRange": {"date_from": filters.get("date_from"), "date_to": filters.get("date_to")}}
    if kind == "RETENTION":
        fields(filters, common + " target_entity returning_entity retention_type period total_intervals "
               "retention_reference cumulative", "historical retention")
        node["retentionFilter"] = {
            "targetEntity": filters.get("target_entity"), "returningEntity": filters.get("returning_entity"),
            "retentionType": filters.get("retention_type"), "period": filters.get("period") or "Day",
            "totalIntervals": filters.get("total_intervals", 8),
            "retentionReference": filters.get("retention_reference", "total"), "cumulative": filters.get("cumulative"),
        }
        return node
    extra = (" display breakdown breakdown_type" if kind == "TRENDS" else
             " funnel_window_interval funnel_window_interval_unit funnel_order_type funnel_viz_type exclusions")
    fields(filters, common + " interval events actions" + extra, "historical " + kind)
    if filters.get("actions"):
        raise Unsupported("Historical actions require manual mapping")
    events = filters.get("events")
    if not isinstance(events, list):
        raise Unsupported("Missing historical event list")
    ordered = []
    for position, event in enumerate(events):
        fields(event, "type id name order math properties", "historical event")
        if event.get("type", "events") != "events":
            raise Unsupported("Requires an event series")
        order = event.get("order", position)
        if type(order) is not int or any(existing[0] == order for existing in ordered):
            raise Unsupported("Invalid historical event order")
        ordered.append((order, {"kind": "EventsNode", "event": event.get("id"), "math": event.get("math"),
                                "properties": event.get("properties")}))
    node.update(series=[entry for _, entry in sorted(ordered)], interval=filters.get("interval") or "day")
    if kind == "TRENDS":
        node["trendsFilter"] = {"display": filters.get("display") or "ActionsLineGraph"}
        if filters.get("breakdown") is not None:
            node["breakdownFilter"] = {"breakdown": filters["breakdown"],
                                       "breakdown_type": filters.get("breakdown_type") or "event"}
    else:
        node["funnelsFilter"] = {
            "funnelWindowInterval": filters.get("funnel_window_interval", 14),
            "funnelWindowIntervalUnit": filters.get("funnel_window_interval_unit", "day"),
            "funnelOrderType": filters.get("funnel_order_type", "ordered"),
            "funnelVizType": filters.get("funnel_viz_type", "steps"), "exclusions": filters.get("exclusions"),
        }
    return node


def granularity(grain, project):
    if grain not in {"day", "week", "month"} or (grain == "week" and project.get("week_start_day") != 1):
        raise Unsupported("Requires daily, monthly or Monday-start weekly buckets")
    return grain


def check_period_count(dates, grain, limit):
    if "date_preset" in dates:
        days = int(dates["date_preset"].removeprefix("utc_days_")) + 1
        # These presets span at most 367 days, well inside both coarser bucket limits.
        if grain != "day":
            return
        count = days
    else:
        start = date.fromisoformat(dates["date_from"][:10])
        last = date.fromisoformat(dates["date_to"][:10]) - timedelta(days=1)
        if grain == "day":
            count = (last - start).days + 1
        elif grain == "week":
            count = ((last - start).days + start.weekday()) // 7 + 1
        else:
            count = (last.year - start.year) * 12 + last.month - start.month + 1
    if count > limit:
        raise Unsupported(f"Date range exceeds the destination limit of {limit} {grain} buckets")


def event_name(value):
    if not isinstance(value, str) or not 1 <= len(value) <= 255 or value != value.strip() or "\x00" in value:
        raise Unsupported("Requires a named event of 1–255 characters")
    if value in {"$all", "$all_events"}:
        raise Unsupported("Wildcard events require manual migration")
    return value


def funnel(node, project):
    fields(node, "kind version series interval dateRange properties filterTestAccounts funnelsFilter", "funnel")
    options = node.get("funnelsFilter") or {}
    fields(options, "funnelOrderType funnelVizType funnelWindowInterval funnelWindowIntervalUnit exclusions "
           "funnelStepReference layout", "funnel option")
    if (options.get("funnelOrderType", "ordered") != "ordered" or options.get("exclusions")
            or options.get("funnelVizType", "steps") not in {"steps", "trends"}
            or options.get("funnelStepReference", "total") != "total"):
        raise Unsupported("Requires ordered person steps with no exclusions and total conversion")
    amount = options.get("funnelWindowInterval", 14)
    factor = {"hour": 1, "day": 24, "week": 168}.get(options.get("funnelWindowIntervalUnit", "day"))
    if type(amount) is not int or not factor or not 1 <= amount * factor <= 2160:
        raise Unsupported("Requires a conversion window from 1 to 2160 whole hours")
    series = node.get("series")
    if not isinstance(series, list) or not 2 <= len(series) <= 10:
        raise Unsupported("Requires 2–10 ordered events")
    steps = []
    for entry in series:
        fields(entry, "kind version event name properties math", "funnel step")
        if entry.get("kind") != "EventsNode" or entry.get("math") is not None:
            raise Unsupported("Requires named event steps without calculated measures")
        props = exact_property([node.get("properties") or [], entry.get("properties") or []])
        steps.append({"event": event_name(entry.get("event")), **props})
    return {"steps": steps, "window_hours": amount * factor,
            "granularity": granularity(node.get("interval") or "day", project)}


def retention(node, project):
    fields(node, "kind version dateRange properties filterTestAccounts retentionFilter", "retention")
    opt = node.get("retentionFilter") or {}
    fields(opt, "retentionType targetEntity returningEntity period totalIntervals cumulative retentionReference "
           "timeWindowMode minimumOccurrences aggregationType", "retention option")
    if (node.get("properties") or opt.get("retentionType") not in {"retention_first_time", "retention_first_ever_occurrence"}
            or opt.get("cumulative") or opt.get("retentionReference", "total") != "total"
            or opt.get("timeWindowMode", "strict_calendar_dates") != "strict_calendar_dates"
            or opt.get("minimumOccurrences", 1) != 1 or opt.get("aggregationType", "count") != "count"):
        raise Unsupported("Requires first-time person retention, exact calendar returns and total cohort counts")
    period = opt.get("period", "Day")
    count = opt.get("totalIntervals", 8)
    if period not in {"Day", "Week"} or type(count) is not int or not 2 <= count <= 31:
        raise Unsupported("Requires 2–31 daily or weekly periods")
    definition = {"period": granularity(period.lower(), project), "horizon": count - 1}
    for key, field in [("targetEntity", "start_event"), ("returningEntity", "return_event")]:
        entity = opt.get(key)
        fields(entity, "type kind name id properties order", "retention event")
        if entity.get("type", "events") != "events" or entity.get("kind", "EventsNode") != "EventsNode" or entity.get("properties"):
            raise Unsupported("Requires unfiltered named start and return events")
        definition[field] = event_name(entity.get("id"))
    return definition


def translate(record, project, allow_behavioral):
    node = record.get("query")
    if not node and isinstance(record.get("filters"), dict):
        node = legacy_query(record["filters"])
    if isinstance(node, dict) and node.get("kind") == "InsightVizNode":
        fields(node, "kind source version full showHeader showTable showLegend embedded noHeader", "visualization")
        node = node.get("source")
    kind = node.get("kind") if isinstance(node, dict) else None
    if kind not in {"TrendsQuery", "FunnelsQuery", "RetentionQuery"}:
        raise Unsupported(f"Unsupported insight query: {kind}")
    if node.get("filterTestAccounts") or project.get("timezone") not in {"UTC", "Etc/UTC", "GMT"}:
        raise Unsupported("Requires a UTC source project and test-account filtering disabled")
    if kind != "TrendsQuery":
        is_funnel = kind == "FunnelsQuery"
        mapped_kind = "funnel" if is_funnel else "retention"
        definition = funnel(node, project) if is_funnel else retention(node, project)
        date_range = node.get("dateRange") or {}
        fields(date_range, "date_from date_to explicitDate excludeIncompletePeriods", "date range")
        if not is_funnel and not (date_range.get("date_from") or date_range.get("date_to")):
            if definition["period"] == "week":
                raise Unsupported("Weekly retention requires explicit source date bounds")
            date_range = {**date_range, "date_from": f"-{definition['horizon']}d"}
        dates = trend_dates(date_range)
        if dates.get("date_preset") == "max":
            raise Unsupported("Behavioral insights require bounded dates")
        if is_funnel:
            check_period_count(dates, definition["granularity"], 4000)
        else:
            check_period_count(dates, definition["period"], 366 if definition["period"] == "day" else 104)
        notice = FUNNEL_NOTICE if is_funnel else RETENTION_NOTICE
        if not allow_behavioral:
            raise Unsupported(f"{notice} Use --translate-behavioral to accept these semantics.")
        return {"name": named(record), "query": {"kind": mapped_kind, **dates,
                "definition": json.dumps(definition, separators=(",", ":"), sort_keys=True, ensure_ascii=False)}}
    fields(node, "kind version series interval dateRange properties trendsFilter filterTestAccounts breakdownFilter", "trend")
    grain = granularity(node.get("interval") or "day", project)
    settings = node.get("trendsFilter") or {}
    fields(settings, "display showLegend showValuesOnSeries", "trend display")
    if settings.get("display", "ActionsLineGraph") != "ActionsLineGraph":
        raise Unsupported("Only line trends are supported")
    series = node.get("series")
    if not isinstance(series, list) or len(series) != 1:
        raise Unsupported("Requires one event series")
    event = series[0]
    fields(event, "kind version event name math properties", "series")
    name = event_name(event.get("event"))
    system_events = {"$identify", "$groupidentify", "$create_alias", "$engage", "$snapshot",
                     "$snapshot_items", "$error_issue_status", "$all"}
    if event.get("kind") != "EventsNode" or name in system_events:
        raise Unsupported("Requires a named capture event")
    metric = {"total": "events.capture_events", "dau": "events.unique_users"}.get(event.get("math") or "total")
    if not metric:
        raise Unsupported("Requires total event count or unique people")
    query = {"metric": metric, "event_name": name, "granularity": grain,
             **trend_dates(node.get("dateRange") or {}),
             **exact_property([node.get("properties") or [], event.get("properties") or []])}
    breakdown = node.get("breakdownFilter") or {}
    fields(breakdown, "breakdown_type breakdown", "breakdown")
    if breakdown:
        key = breakdown.get("breakdown")
        if breakdown.get("breakdown_type", "event") != "event" or not isinstance(key, str) or not key.strip():
            raise Unsupported("Only a single event-property breakdown is supported")
        query["breakdown_property"] = key
    return {"name": named(record), "query": query}


def dashboard_draft(board, insights):
    if any(board.get(k) for k in ("filters", "persisted_filters", "quick_filter_ids", "variables", "persisted_variables")):
        raise Unsupported("Dashboard-level filters or variables need manual migration")
    tiles = board.get("tiles")
    if not isinstance(tiles, list) or len(tiles) > 32:
        raise Unsupported("Requires an ordered list of at most 32 tiles")
    ids, problems = [], []
    for position, tile in enumerate(tiles, 1):
        ref = tile.get("insight") if isinstance(tile, dict) else None
        key = ref.get("id") if isinstance(ref, dict) else ref
        if type(key) is not int or key not in insights:
            problems.append(f"tile {position}: missing or unsupported insight {key}")
        elif insights[key] in ids:
            problems.append(f"tile {position}: duplicate insight {key}")
        elif tile.get("filters") or tile.get("filters_overrides") or tile.get("variables"):
            problems.append(f"tile {position}: unsupported overrides")
        else:
            ids.append(insights[key])
    if problems:
        raise Unsupported("; ".join(problems))
    return {"name": named(board), "tiles": ids}


def destination(resource, key, draft, args, headers):
    if args.dry_run:
        return "planned"
    collection_url = f"{args.destination}/analytics/api/{resource}"
    scope = "?" + urlencode({"api_key": args.target_project})
    status, existing = fetch(f"{collection_url}/{key}{scope}", headers, expected=(404,))
    if status == 404:
        if args.verify:
            raise Conflict("Destination object is missing")
        status, existing = fetch(collection_url + scope, headers, {**draft, "import_id": key}, expected=(409,))
        if status == 409:
            _, existing = fetch(f"{collection_url}/{key}{scope}", headers)
        else:
            if existing.get("id") != key:
                raise ValueError("Destination did not honor the import ID")
            return "imported"
    if any(existing.get(field) != value for field, value in draft.items()):
        raise Conflict("Destination differs from source; existing object preserved")
    return "verified" if args.verify else "unchanged"


def migrate(args):
    source = origin(args.posthog_host)
    if not args.project_id or not re.fullmatch(r"[1-9]\d*", args.project_id) or not args.personal_api_key:
        raise ValueError("Set POSTHOG_PROJECT_ID and POSTHOG_PERSONAL_API_KEY")
    base = f"{source}/api/projects/{args.project_id}"
    source_headers = {"Authorization": "Bearer " + args.personal_api_key}
    target_headers = {}
    if not args.dry_run:
        if not args.destination or not args.target_project:
            raise ValueError("Set IMPORT_LIVE_URL and HOGFLARE_API_KEY")
        args.destination = origin(args.destination)
        client, secret = os.getenv("CF_ACCESS_CLIENT_ID"), os.getenv("CF_ACCESS_CLIENT_SECRET")
        if client and secret:
            target_headers = {"CF-Access-Client-Id": client, "CF-Access-Client-Secret": secret}
        elif not client and not secret and os.getenv("HOGFLARE_REVIEWER_PASSWORD"):
            credentials = "reviewer:" + os.environ["HOGFLARE_REVIEWER_PASSWORD"]
            target_headers["Authorization"] = "Basic " + base64.b64encode(credentials.encode()).decode()
        else:
            raise ValueError("Set both Access service-token credentials or a native reviewer password")

    _, project = fetch(base + "/", source_headers)
    mapped, report = {}, []

    def process(resource, record, make_draft):
        source_key = source_id(record)
        key = str(uuid.uuid5(uuid.NAMESPACE_URL, f"{base}/{resource}/{source_key}/"))
        row = {"resource": resource, "source_id": source_key, "name": record.get("name") or record.get("derived_name")}
        try:
            draft = make_draft(record)
            row["status"] = destination(resource, key, draft, args, target_headers)
            row["destination_id"] = key
            row["destination_path"] = f"/dashboards?id={key}"
            if resource == "insights":
                kind = draft["query"].get("kind")
                path = {"funnel": "/analytics/funnels", "retention": "/analytics/retention"}.get(kind, "/analytics")
                row["destination_path"] = f"{path}?insight={key}"
                if kind:
                    row["translation_notice"] = FUNNEL_NOTICE if kind == "funnel" else RETENTION_NOTICE
                mapped[source_key] = key
        except (Unsupported, Conflict) as error:
            row.update(status="unsupported" if isinstance(error, Unsupported) else "conflict", reason=str(error))
        report.append(row)

    seen = set()
    for insight in collection(base, source_headers, "insights", {"saved": "true", "limit": 100}):
        key = source_id(insight)
        if key not in seen and not insight.get("deleted"):
            process("insights", insight, lambda entry: translate(entry, project, args.translate_behavioral))
            seen.add(key)
    for summary in collection(base, source_headers, "dashboards", {"limit": 100}):
        if summary.get("deleted"):
            continue
        key = source_id(summary)
        _, board = fetch(f"{base}/dashboards/{key}/", source_headers)
        if source_id(board) != key:
            raise ValueError("Dashboard detail returned another ID")
        for tile in board.get("tiles") or []:
            ref = tile.get("insight") if isinstance(tile, dict) else None
            insight_id = ref.get("id") if isinstance(ref, dict) else ref
            if type(insight_id) is int and insight_id > 0 and insight_id not in seen:
                status, insight = fetch(f"{base}/insights/{insight_id}/", source_headers, expected=(404,))
                if status == 200 and not insight.get("deleted"):
                    if source_id(insight) != insight_id:
                        raise ValueError("Insight detail returned another ID")
                    process("insights", insight, lambda entry: translate(entry, project, args.translate_behavioral))
                seen.add(insight_id)
        process("dashboards", board, lambda entry: dashboard_draft(entry, mapped))
    print(json.dumps({"source": base, "mode": "plan" if args.dry_run else "verify" if args.verify else "import",
                      "objects": report}, indent=2))
    return 2 if any(row["status"] in {"unsupported", "conflict"} for row in report) else 0


if __name__ == "__main__":
    parser = argparse.ArgumentParser(prog="import_posthog --saved-analytics", description=__doc__)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--dry-run", action="store_true", help="read the source and print the source-to-target plan")
    mode.add_argument("--verify", action="store_true", help="read both sides and report missing or changed objects")
    parser.add_argument("--posthog-host", default=os.getenv("POSTHOG_HOST", "https://us.posthog.com"))
    parser.add_argument("--project-id", default=os.getenv("POSTHOG_PROJECT_ID"))
    parser.add_argument("--destination", default=os.getenv("IMPORT_LIVE_URL"))
    parser.add_argument("--target-project", default=os.getenv("HOGFLARE_API_KEY"))
    parser.add_argument("--translate-behavioral", action="store_true",
                        help="accept the reported funnel and retention measurement differences")
    parser.set_defaults(personal_api_key=os.getenv("POSTHOG_PERSONAL_API_KEY"))
    try:
        sys.exit(migrate(parser.parse_args()))
    except (OSError, URLError, ValueError) as error:
        sys.exit("Saved analytics import failed: " + str(error))
