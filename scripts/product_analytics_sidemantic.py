# /// script
# requires-python = ">=3.11"
# dependencies = [
#   "duckdb==1.5.6",
#   "sqlctx @ git+https://github.com/sidequery/sqlctx@7bacd6329eb011a33fc50163b1845f78219bb2f4",
# ]
# ///

from __future__ import annotations

import hashlib
import json
import os
import re
import sys
import time
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any

SNAPSHOT_EVENT = "$snapshot"
SNAPSHOT_ITEMS_EVENT = "$snapshot_items"
IDENTIFIER_RE = re.compile(r"^[A-Za-z0-9_]+(?:\.[A-Za-z0-9_]+)*$")
NUMERIC_LITERAL_RE = re.compile(r"^-?\d+(?:\.\d+)?$")
GRANULARITIES = {"hour", "day", "week", "month"}
ANALYTICS_BREAKDOWN_LIMIT = 10
LEADERBOARD_PANELS = [
    "top_events",
    "top_pages",
    "domains",
    "referring_domains",
    "referrers",
    "browsers",
    "operating_systems",
    "devices",
    "countries",
    "regions",
    "cities",
    "timezones",
    "asns",
    "utm_sources",
    "utm_campaigns",
]
CHART_PANELS = {"summary", "series", "focus_breakdown", *LEADERBOARD_PANELS}
TIME_DIMENSIONS = {
    "events": "event_time",
    "pageviews": "event_time",
    "sessions": "session_start_at",
}
DEFAULT_DIMENSIONS = {
    "events": "events.event_type",
    "pageviews": "pageviews.pathname",
    "sessions": "sessions.landing_path",
}
BUILTIN_BREAKDOWN_DIMENSIONS = {
    "events.event_type",
    "events.pathname",
    "pageviews.pathname",
    "pageviews.event_type",
    "pageviews.host",
    "pageviews.referrer_domain",
    "pageviews.referrer",
    "events.browser",
    "events.geo_country_code",
    "events.geo_region",
    "events.geo_city",
}
PANEL_DIMENSIONS = {
    "top_events": {
        "events": "events.event_type",
        "pageviews": "pageviews.event_type",
    },
    "top_pages": {
        "events": "events.pathname",
        "pageviews": "pageviews.pathname",
        "sessions": "sessions.landing_path",
    },
    "domains": {
        "events": "events.host",
        "pageviews": "pageviews.host",
    },
    "referring_domains": {
        "events": "events.referrer_domain",
        "pageviews": "pageviews.referrer_domain",
        "sessions": "sessions.referrer_domain",
    },
    "referrers": {
        "events": "events.referrer",
        "pageviews": "pageviews.referrer",
        "sessions": "sessions.referrer",
    },
    "browsers": {
        "events": "events.browser",
        "pageviews": "pageviews.browser",
        "sessions": "sessions.browser",
    },
    "operating_systems": {
        "events": "events.os",
        "pageviews": "pageviews.os",
        "sessions": "sessions.os",
    },
    "devices": {
        "events": "events.device_type",
        "pageviews": "pageviews.device_type",
        "sessions": "sessions.device_type",
    },
    "countries": {
        "events": "events.geo_country_code",
        "pageviews": "pageviews.geo_country_code",
        "sessions": "sessions.geo_country_code",
    },
    "regions": {
        "events": "events.geo_region",
        "pageviews": "pageviews.geo_region",
        "sessions": "sessions.geo_region",
    },
    "cities": {
        "events": "events.geo_city",
        "pageviews": "pageviews.geo_city",
        "sessions": "sessions.geo_city",
    },
    "timezones": {
        "events": "events.geo_timezone",
        "pageviews": "pageviews.geo_timezone",
        "sessions": "sessions.geo_timezone",
    },
    "asns": {
        "events": "events.cf_asn",
        "pageviews": "pageviews.cf_asn",
        "sessions": "sessions.cf_asn",
    },
    "utm_sources": {
        "events": "events.utm_source",
        "pageviews": "pageviews.utm_source",
        "sessions": "sessions.utm_source",
    },
    "utm_campaigns": {
        "events": "events.utm_campaign",
        "pageviews": "pageviews.utm_campaign",
    },
}
METRICS = {
    "events.capture_events": {
        "model": "events",
        "metric": "capture_events",
        "label": "Events",
        "display": "count",
        "context_key": "event_count",
    },
    "pageviews.pageviews": {
        "model": "pageviews",
        "metric": "pageviews",
        "label": "Pageviews",
        "display": "count",
        "context_key": "pageviews",
    },
    "events.unique_users": {
        "model": "events",
        "metric": "unique_users",
        "label": "Users",
        "display": "count",
    },
    "sessions.session_count": {
        "model": "sessions",
        "metric": "session_count",
        "label": "SDK sessions",
        "display": "count",
        "context_key": "session_count",
    },
    "sessions.average_session_seconds": {
        "model": "sessions",
        "metric": "average_session_seconds",
        "label": "Avg session",
        "display": "seconds",
    },
    "events.snapshot_events": {
        "model": "events",
        "metric": "snapshot_events",
        "label": "Replay chunks",
        "display": "count",
        "context_key": "recordings",
    },
}
QUERY_METRICS = {
    "events.capture_events",
    "events.unique_users",
    "pageviews.pageviews",
    "sessions.session_count",
    "sessions.average_session_seconds",
}
METRIC_ALIASES = {
    "events.event_count": "events.capture_events",
}
DIMENSIONS = {
    "events.event_type": {
        "model": "events",
        "dimension": "event_type",
        "label": "Event",
        "title": "Events",
    },
    "events.pathname": {
        "model": "events",
        "dimension": "pathname",
        "label": "Page",
        "title": "Pages",
    },
    "events.browser": {
        "model": "events",
        "dimension": "browser",
        "label": "Browser",
        "title": "Browsers",
    },
    "events.os": {
        "model": "events",
        "dimension": "os",
        "label": "OS",
        "title": "Operating systems",
    },
    "events.device_type": {
        "model": "events",
        "dimension": "device_type",
        "label": "Device type",
        "title": "Devices",
    },
    "events.host": {
        "model": "events",
        "dimension": "host",
        "label": "Host",
        "title": "Domains",
    },
    "events.referrer_domain": {
        "model": "events",
        "dimension": "referrer_domain",
        "label": "Referring domain",
        "title": "Referring domains",
    },
    "events.referrer": {
        "model": "events",
        "dimension": "referrer",
        "label": "Referrer",
        "title": "Referrers",
    },
    "events.geo_country_code": {
        "model": "events",
        "dimension": "geo_country_code",
        "label": "Country",
        "title": "Countries",
    },
    "events.geo_region": {
        "model": "events",
        "dimension": "geo_region",
        "label": "Region",
        "title": "Regions",
    },
    "events.geo_city": {
        "model": "events",
        "dimension": "geo_city",
        "label": "City",
        "title": "Cities",
    },
    "events.geo_timezone": {
        "model": "events",
        "dimension": "geo_timezone",
        "label": "Timezone",
        "title": "Timezones",
    },
    "events.cf_colo": {
        "model": "events",
        "dimension": "cf_colo",
        "label": "Cloudflare colo",
        "title": "Cloudflare colos",
    },
    "events.cf_asn": {
        "model": "events",
        "dimension": "cf_asn",
        "label": "ASN",
        "title": "ASNs",
        "type": "numeric",
    },
    "events.utm_source": {
        "model": "events",
        "dimension": "utm_source",
        "label": "UTM source",
        "title": "UTM sources",
    },
    "events.utm_campaign": {
        "model": "events",
        "dimension": "utm_campaign",
        "label": "UTM campaign",
        "title": "UTM campaigns",
    },
    "pageviews.pathname": {
        "model": "pageviews",
        "dimension": "pathname",
        "label": "Page",
        "title": "Pages",
    },
    "pageviews.event_type": {
        "model": "pageviews",
        "dimension": "event_type",
        "label": "Event",
        "title": "Events",
    },
    "pageviews.host": {
        "model": "pageviews",
        "dimension": "host",
        "label": "Host",
        "title": "Domains",
    },
    "pageviews.referrer_domain": {
        "model": "pageviews",
        "dimension": "referrer_domain",
        "label": "Referring domain",
        "title": "Referring domains",
    },
    "pageviews.referrer": {
        "model": "pageviews",
        "dimension": "referrer",
        "label": "Referrer",
        "title": "Referrers",
    },
    "pageviews.browser": {
        "model": "pageviews",
        "dimension": "browser",
        "label": "Browser",
        "title": "Browsers",
    },
    "pageviews.os": {
        "model": "pageviews",
        "dimension": "os",
        "label": "OS",
        "title": "Operating systems",
    },
    "pageviews.device_type": {
        "model": "pageviews",
        "dimension": "device_type",
        "label": "Device type",
        "title": "Devices",
    },
    "pageviews.geo_country_code": {
        "model": "pageviews",
        "dimension": "geo_country_code",
        "label": "Country",
        "title": "Countries",
    },
    "pageviews.geo_region": {
        "model": "pageviews",
        "dimension": "geo_region",
        "label": "Region",
        "title": "Regions",
    },
    "pageviews.geo_city": {
        "model": "pageviews",
        "dimension": "geo_city",
        "label": "City",
        "title": "Cities",
    },
    "pageviews.geo_timezone": {
        "model": "pageviews",
        "dimension": "geo_timezone",
        "label": "Timezone",
        "title": "Timezones",
    },
    "pageviews.cf_colo": {
        "model": "pageviews",
        "dimension": "cf_colo",
        "label": "Cloudflare colo",
        "title": "Cloudflare colos",
    },
    "pageviews.cf_asn": {
        "model": "pageviews",
        "dimension": "cf_asn",
        "label": "ASN",
        "title": "ASNs",
        "type": "numeric",
    },
    "pageviews.utm_source": {
        "model": "pageviews",
        "dimension": "utm_source",
        "label": "UTM source",
        "title": "UTM sources",
    },
    "pageviews.utm_campaign": {
        "model": "pageviews",
        "dimension": "utm_campaign",
        "label": "UTM campaign",
        "title": "UTM campaigns",
    },
    "sessions.landing_path": {
        "model": "sessions",
        "dimension": "landing_path",
        "label": "Landing path",
        "title": "Landing paths",
    },
    "sessions.browser": {
        "model": "sessions",
        "dimension": "browser",
        "label": "Browser",
        "title": "Browsers",
    },
    "sessions.os": {
        "model": "sessions",
        "dimension": "os",
        "label": "OS",
        "title": "Operating systems",
    },
    "sessions.device_type": {
        "model": "sessions",
        "dimension": "device_type",
        "label": "Device type",
        "title": "Devices",
    },
    "sessions.referrer_domain": {
        "model": "sessions",
        "dimension": "referrer_domain",
        "label": "Referring domain",
        "title": "Referring domains",
    },
    "sessions.referrer": {
        "model": "sessions",
        "dimension": "referrer",
        "label": "Referrer",
        "title": "Referrers",
    },
    "sessions.geo_country_code": {
        "model": "sessions",
        "dimension": "geo_country_code",
        "label": "Country",
        "title": "Countries",
    },
    "sessions.geo_region": {
        "model": "sessions",
        "dimension": "geo_region",
        "label": "Region",
        "title": "Regions",
    },
    "sessions.geo_city": {
        "model": "sessions",
        "dimension": "geo_city",
        "label": "City",
        "title": "Cities",
    },
    "sessions.geo_timezone": {
        "model": "sessions",
        "dimension": "geo_timezone",
        "label": "Timezone",
        "title": "Timezones",
    },
    "sessions.cf_colo": {
        "model": "sessions",
        "dimension": "cf_colo",
        "label": "Cloudflare colo",
        "title": "Cloudflare colos",
    },
    "sessions.cf_asn": {
        "model": "sessions",
        "dimension": "cf_asn",
        "label": "ASN",
        "title": "ASNs",
        "type": "numeric",
    },
    "sessions.utm_source": {
        "model": "sessions",
        "dimension": "utm_source",
        "label": "UTM source",
        "title": "UTM sources",
    },
}


def main() -> None:
    if sys.argv[1:] == ["--cache-path"]:
        print(AnalyticsConfig.from_env().preagg_database.absolute())
        return
    if len(sys.argv) > 1 and sys.argv[1] == "--serve":
        serve()
        return

    query = json.loads(sys.argv[1]) if len(sys.argv) > 1 else json.load(sys.stdin)
    config = AnalyticsConfig.from_env()
    runner = SidemanticAnalytics(config)
    print(json.dumps(runner.run(query), separators=(",", ":")))


def serve() -> None:
    config = AnalyticsConfig.from_env()
    runner = SidemanticAnalytics(config)
    for line in sys.stdin:
        line = line.strip()
        if not line:
            continue
        request_id = None
        try:
            query = json.loads(line)
            request_id = query.get("_request_id")
            response = {"ok": True, "request_id": request_id, "result": runner.run(query)}
        except Exception as exc:
            response = {"ok": False, "request_id": request_id, "error": str(exc)}
        print(json.dumps(response, separators=(",", ":")), flush=True)


class AnalyticsConfig:
    def __init__(
        self,
        *,
        account_id: str,
        bucket: str,
        token: str,
        events_table: str,
        persons_table: str,
        model_dir: Path,
        preagg_enabled: bool,
        preagg_refresh: bool,
        preagg_schema: str,
        preagg_database: Path,
        preagg_refresh_interval_seconds: int,
        preagg_full_refresh_interval_seconds: int,
        project: str,
        local_database: Path | None,
    ) -> None:
        self.account_id = account_id
        self.bucket = bucket
        self.token = token
        self.events_table = events_table
        self.persons_table = persons_table
        self.model_dir = model_dir
        self.preagg_enabled = preagg_enabled
        self.preagg_refresh = preagg_refresh
        self.preagg_schema = preagg_schema
        self.preagg_database = preagg_database
        self.preagg_refresh_interval_seconds = preagg_refresh_interval_seconds
        self.preagg_full_refresh_interval_seconds = preagg_full_refresh_interval_seconds
        self.project = project
        self.local_database = local_database

    @classmethod
    def from_env(cls) -> "AnalyticsConfig":
        project = env_required_any("POSTHOG_API_KEY", "POSTHOG_PROJECT_API_KEY")
        local_path = os.environ.get("HOGFLARE_ANALYTICS_LOCAL_DATABASE")
        local_database = Path(local_path).resolve(strict=True) if local_path else None
        if local_database is not None and not local_database.is_file():
            raise ValueError("HOGFLARE_ANALYTICS_LOCAL_DATABASE must be an existing DuckDB file")
        account_id = (
            "local"
            if local_database
            else env_required_any("HOGFLARE_ANALYTICS_ACCOUNT_ID", "HOGFLARE_REPLAY_ACCOUNT_ID")
        )
        bucket = (
            "local"
            if local_database
            else env_required_any("HOGFLARE_ANALYTICS_BUCKET", "HOGFLARE_REPLAY_BUCKET")
        )
        events_table = (
            os.environ.get("HOGFLARE_ANALYTICS_EVENTS_TABLE")
            or os.environ.get("HOGFLARE_REPLAY_EVENTS_TABLE")
            or ("events" if local_database else "default.hogflare_events")
        )
        persons_table = os.environ.get("HOGFLARE_ANALYTICS_PERSONS_TABLE") or infer_persons_table(
            events_table
        )
        for name, value in {
            "HOGFLARE_ANALYTICS_EVENTS_TABLE": events_table,
            "HOGFLARE_ANALYTICS_PERSONS_TABLE": persons_table,
        }.items():
            if not IDENTIFIER_RE.match(value):
                raise ValueError(f"{name} must be a dotted SQL identifier")
        preagg_schema = os.environ.get("HOGFLARE_ANALYTICS_PREAGG_SCHEMA") or "sidemantic_preagg"
        if not IDENTIFIER_RE.match(preagg_schema):
            raise ValueError("HOGFLARE_ANALYTICS_PREAGG_SCHEMA must be a SQL identifier")
        preagg_refresh_interval_seconds = int(
            os.environ.get("HOGFLARE_ANALYTICS_PREAGG_REFRESH_INTERVAL_SECONDS") or "3600"
        )
        if preagg_refresh_interval_seconds <= 0:
            raise ValueError("HOGFLARE_ANALYTICS_PREAGG_REFRESH_INTERVAL_SECONDS must be positive")
        preagg_full_refresh_interval_seconds = int(
            os.environ.get("HOGFLARE_ANALYTICS_PREAGG_FULL_REFRESH_INTERVAL_SECONDS") or "86400"
        )
        if preagg_full_refresh_interval_seconds <= 0:
            raise ValueError("HOGFLARE_ANALYTICS_PREAGG_FULL_REFRESH_INTERVAL_SECONDS must be positive")
        preagg_database = Path(
            os.environ.get("HOGFLARE_ANALYTICS_PREAGG_DATABASE")
            or f"/tmp/hogflare-analytics-{account_id}-{bucket}.duckdb"
        )

        # A rollup only contains data for one project, warehouse and model revision.
        # Distinct filenames also avoid unrelated DuckDB writer locks.
        source_id = json.dumps(
            ["analytics-v2", project, account_id, bucket, str(local_database), events_table, persons_table]
        )
        suffix = hashlib.sha256(source_id.encode()).hexdigest()[:24]
        preagg_database = preagg_database.with_name(f"{preagg_database.stem}-{suffix}.duckdb")
        if preagg_database.is_symlink():
            raise ValueError("pre-aggregation database must not be a symlink")
        if local_database and (
            local_database == preagg_database.resolve()
            or (preagg_database.exists() and preagg_database.samefile(local_database))
        ):
            raise ValueError("warehouse and pre-aggregation database must be separate files")
        return cls(
            account_id=account_id,
            bucket=bucket,
            project=project,
            local_database=local_database,
            token=""
            if local_database
            else env_required_any(
                "HOGFLARE_ANALYTICS_R2_SQL_TOKEN",
                "HOGFLARE_REPLAY_R2_SQL_TOKEN",
            ),
            events_table=events_table,
            persons_table=persons_table,
            model_dir=Path(os.environ.get("HOGFLARE_ANALYTICS_MODEL_DIR") or "models"),
            preagg_enabled=env_flag("HOGFLARE_ANALYTICS_PREAGG", default=True),
            preagg_refresh=env_flag("HOGFLARE_ANALYTICS_PREAGG_REFRESH", default=True),
            preagg_schema=preagg_schema,
            preagg_database=preagg_database,
            preagg_refresh_interval_seconds=preagg_refresh_interval_seconds,
            preagg_full_refresh_interval_seconds=preagg_full_refresh_interval_seconds,
        )

    @property
    def warehouse_name(self) -> str:
        return f"{self.account_id}_{self.bucket}"

    @property
    def catalog_endpoint(self) -> str:
        return f"https://catalog.cloudflarestorage.com/{self.account_id}/{self.bucket}"

    @property
    def attached_events_table(self) -> str:
        return f"iceberg_catalog.{self.events_table}"

    @property
    def attached_persons_table(self) -> str:
        return f"iceberg_catalog.{self.persons_table}"


class SidemanticAnalytics:
    def __init__(self, config: AnalyticsConfig) -> None:
        from sqlctx import SemanticLayer, load_from_directory
        from sqlctx.core.dimension import Dimension

        self.config = config
        config.preagg_database.parent.mkdir(parents=True, exist_ok=True)
        self.layer = SemanticLayer(
            connection=f"duckdb:///{config.preagg_database.resolve()}",
            auto_register=False,
            use_preaggregations=config.preagg_enabled,
            preagg_schema=config.preagg_schema,
            engine="python",
        )
        con = self.layer.adapter.raw_connection
        con.execute("set timezone='UTC'")
        if config.local_database:
            con.execute(f"attach {sql_string(str(config.local_database))} as iceberg_catalog (read_only)")
        else:
            self._connect_iceberg()
        # Iceberg timestamp columns can be TIMESTAMPTZ, while older local warehouses
        # used TIMESTAMP. Cast in the UTC session before grouping or returning
        # Python values so both use the same ISO bucket labels and clock.
        for view, table, timestamps in [
            ("project_events", config.attached_events_table, ("timestamp", "created_at", "person_created_at")),
            ("project_persons", config.attached_persons_table, ("created_at", "updated_at")),
        ]:
            clocks = ", ".join(f"cast({column} as timestamp) as {column}" for column in timestamps)
            con.execute(
                f"create temp view {view} as select * replace ({clocks}) "
                f"from {table} where api_key = {sql_string(config.project)}"
            )
        load_from_directory(self.layer, str(config.model_dir))
        self._bind_model_tables()
        self.base_sql = {name: model.sql for name, model in self.layer.graph.models.items() if model.sql}
        for name in ("events", "pageviews"):
            self.layer.graph.models[name].dimensions.append(
                Dimension(name="selected_property", type="categorical")
            )
        self.dynamic_source = False
        self._next_preagg_refresh_at = 0.0
        self._materialize_preaggregations()

    def run(self, query: dict[str, Any]) -> dict[str, Any]:
        if query.get("api_key") not in (None, self.config.project):
            raise ValueError("query project does not match configured analytics project")
        operation = query.get("operation")
        if operation in ("product_funnel", "product_retention"):
            if operation == "product_funnel":
                from product_funnels import run
            else:
                from product_retention import run
            try:
                return run(self, query)
            except ValueError as exc:
                return {"validation_error": str(exc)}
        if operation == "ai_activity":
            from ai_activity import query_activity

            return query_activity(
                self.layer.adapter.raw_connection, self.base_sql["error_events"],
                {**query, "api_key": self.config.project},
            )
        if operation == "releases":
            from release_impact import query_releases

            return query_releases(self.layer.adapter.raw_connection, self.base_sql, query)
        if operation == "experiments":
            from experiments import query_experiment

            return query_experiment(self.layer.adapter.raw_connection, self.base_sql["events"], query)
        if operation == "issues":
            from issue_queries import query_issues

            return query_issues(
                self.layer.adapter.raw_connection,
                self.base_sql["error_events"],
                self.base_sql["error_issues"],
                query,
            )
        if operation == "sourcemap_upload":
            from issue_sourcemaps import upload_query

            return upload_query({**query, "api_key": self.config.project})
        if operation == "insight_alert_source":
            as_of = utc_timestamp(query.get("as_of"))
            if as_of is None:
                raise ValueError("The alert source query requires as_of")
            team = query.get("team_id")
            if team is not None and type(team) is not int:
                raise ValueError("Invalid alert source team")
            latest = self.layer.adapter.raw_connection.execute(
                "select max(created_at) from project_events where created_at <= ? and (? is null or team_id = ?)",
                [as_of, team, team],
            ).fetchone()[0]
            return {"latest_ingested_at": latest.replace(tzinfo=timezone.utc).isoformat() if latest else None}
        if operation == "insight_alert_value":
            return self._alert_value(query)
        if operation not in (None, "charts"):
            raise ValueError("unknown analytics operation")
        # Rollups always materialize from the full scoped models, never a previous interactive query.
        for name in ("events", "pageviews", "sessions"):
            self.layer.graph.models[name].sql = self.base_sql[name]
        self._materialize_preaggregations()
        metric = metric_def(query.get("metric"))
        dimension = dimension_def(query.get("dimension"), metric["model"])
        property_name = clean(query.get("breakdown_property"))
        if property_name:
            if metric["model"] == "sessions":
                raise ValueError("event property breakdowns require an event or pageview metric")
            dimension = {
                "model": metric["model"],
                "dimension": "selected_property",
                "ref": f"{metric['model']}.selected_property",
                "title": property_name,
                "label": property_name,
            }
        start = utc_timestamp(query.get("date_from"))
        end = utc_timestamp(query.get("date_to"))
        if start and end and start >= end:
            raise ValueError("date_from must be before date_to")
        granularity = granularity_for(query.get("granularity"))
        self._configure_sources(query)
        response = self._current_result(query, metric, dimension, granularity)
        if query.get("panel") == "saved_result":
            model = metric["model"]
            semantic_model = self.layer.graph.models[model]
            measure = semantic_model.get_metric(metric["metric"])
            filters = self._filters_for(model, query)
            filters.extend(f"({predicate})" for predicate in measure.filters or [])
            if measure.sql:
                # Count-distinct and average both exclude null inputs.
                filters.append(f"({measure.sql}) is not null")
            where = " where " + " and ".join(filters) if filters else ""
            latest = self.layer.adapter.raw_connection.execute(
                f"select max({TIME_DIMENSIONS[model]}) from ({semantic_model.sql}) as {model}{where}"
            ).fetchone()[0]
            response["latest_matching_at"] = latest.replace(tzinfo=timezone.utc).isoformat() if latest else None
        if property_name:
            response["focus"]["dimension"] = f"property:{property_name}"
            for panel in response["breakdowns"]:
                if panel["dimension"] == "selected_property":
                    panel["dimension"] = f"property:{property_name}"
        compare_panels = {
            None: ("summary", "series"), "summary": ("summary",),
            "series": ("series",), "saved_result": ("series",),
        }.get(query.get("panel"), ())
        if query.get("compare_previous") and start and end and compare_panels:
            self._configure_sources(query, offset=end - start)
            for panel in compare_panels:
                previous = self._current_result(query, metric, dimension, granularity, panel=panel)[panel]
                if panel == "summary":
                    lookup = {row["semantic_ref"]: row["value"] for row in previous}
                    for row in response["summary"]:
                        row["previous_value"] = lookup[row["semantic_ref"]]
                else:
                    lookup = {row["bucket"]: row["focused_value"] for row in previous}
                    for row in response["series"]:
                        row["previous_value"] = lookup.get(row["bucket"], 0)
        return response

    def _alert_value(self, query: dict[str, Any]) -> dict[str, Any]:
        start = utc_timestamp(query.get("date_from"))
        end = utc_timestamp(query.get("date_to"))
        if start is None or end is None or start >= end:
            raise ValueError("The alert value query requires an ordered, bounded window")
        metric = metric_def(query.get("metric"))
        self._configure_sources(query)
        # Compare against the same warehouse as the ingestion freshness check. A cached
        # rollup may still omit recent events after the warehouse has caught up.
        self.dynamic_source = True
        row = self._one(
            metrics=[metric["ref"]],
            filters=self._filters_for(metric["model"], query),
            skip_default_time_dimensions=True,
        )
        value = row.get(metric["metric"])
        if value is None and metric["ref"] != "sessions.average_session_seconds":
            value = 0
        return {"value": value}

    def _configure_sources(self, query: dict[str, Any], offset: timedelta = timedelta()) -> None:
        from sqlctx.sql.generator import SQLGenerator

        key = query.get("property_key")
        value = query.get("property_value")
        if (key is None) != (value is None) or (key is not None and not key):
            raise ValueError("property_key and property_value must be supplied together")
        predicates = []
        if key is not None:
            predicates.append(f"{property_expression(key)} = {sql_string(str(value))}")
        breakdown_key = clean(query.get("breakdown_property"))
        if query.get("breakdown_value") is not None:
            if not breakdown_key:
                raise ValueError("breakdown_value requires breakdown_property")
            predicates.append(
                f"{property_expression(breakdown_key)} = {sql_string(str(query['breakdown_value']))}"
            )
        # Sessions lack event-level dimensions such as event name, host or a custom
        # property. Qualify sessions by matching events before measuring their full duration.
        matching_filters = semantic_filters_for("events", query)
        session_filters = semantic_filters_for("sessions", query)
        if query.get("distinct_id"):
            matching_filters.append(f"distinct_id = {sql_string(query['distinct_id'])}")
        if query.get("url"):
            matching_filters.append(f"contains(lower(current_url), {sql_string(query['url'].lower())})")
        self.dynamic_source = bool(
            predicates or breakdown_key or offset or query.get("event_name") or matching_filters or session_filters
        )
        for model, column in TIME_DIMENSIONS.items():
            select = "src.*"
            if offset:
                micros = offset // timedelta(microseconds=1)
                select += f" replace ({column} + interval '{micros} microseconds' as {column})"
            conditions = predicates.copy()
            if model in ("events", "pageviews") and breakdown_key:
                select += f", {property_expression(breakdown_key)} as selected_property"
            if model != "sessions" and session_filters:
                conditions.append(
                    f"session_id in (select session_id from ({self.base_sql['sessions']}) sessions "
                    f"where {' and '.join(session_filters)})"
                )
            if model == "sessions":
                if query.get("event_name"):
                    conditions.append(f"event_type = {sql_string(query['event_name'])}")
                conditions.extend(matching_filters)
                if conditions:
                    for boundary, op in (("date_from", ">="), ("date_to", "<")):
                        bound = utc_timestamp(query.get(boundary))
                        if bound:
                            conditions.append(f"event_time {op} {sql_string((bound - offset).isoformat())}")
                    conditions = [
                        f"session_id in (select session_id from ({self.base_sql['events']}) events "
                        f"where {' and '.join(conditions)})"
                    ]
            base = self.base_sql[model]
            model_sql = f"select {select} from ({base}) src"
            if conditions:
                model_sql += " where " + " and ".join(conditions)
            self.layer.graph.models[model].sql = model_sql if self.dynamic_source else base
        # SQLCtx caches compiled SQL per generator, including the bound model source.
        self.generator = SQLGenerator(
            self.layer.graph, dialect="duckdb", preagg_schema=self.config.preagg_schema
        )

    def _current_result(self, query, metric, dimension, granularity, *, panel=None):
        filters = {model: self._filters_for(model, query) for model in TIME_DIMENSIONS}
        panel = panel or clean(query.get("panel"))
        response = self._empty_response(metric, dimension, granularity)
        if panel == "contributors":
            return {**response, **self._contributors(query, metric, filters[metric["model"]])}
        if panel == "saved_result":
            panels = ["series"]
            if query.get("dimension") or query.get("breakdown_property"):
                panels.append("focus_breakdown")
        else:
            panels = [panel] if panel else ["summary", "series", "focus_breakdown", *panel_keys_for_metric(metric)]
        for key in panels:
            if key not in CHART_PANELS:
                raise ValueError("unknown chart panel")
            result = self._run_panel(
                panel=key,
                query=query,
                top_limit=ANALYTICS_BREAKDOWN_LIMIT,
                metric=metric,
                dimension=dimension,
                granularity=granularity,
                events_filters=filters["events"],
                pageviews_filters=filters["pageviews"],
                sessions_filters=filters["sessions"],
                focus_filters=filters[metric["model"]],
            )
            response["summary"].extend(result["summary"])
            response["series"].extend(result["series"])
            for item in result["breakdowns"]:
                if not any(same_breakdown(item, existing) for existing in response["breakdowns"]):
                    response["breakdowns"].append(item)
        return response

    def _contributors(self, query, metric, filters):
        model = metric["model"]
        source = self.layer.graph.models[model].sql
        filters = list(filters)
        # Session membership may depend on a later event in the original date range.
        # Select the clicked bucket only after that population has been constructed.
        for field, operator in (("bucket_from", ">="), ("bucket_to", "<")):
            boundary = utc_timestamp(query.get(field))
            if boundary:
                filters.append(f"{model}.{TIME_DIMENSIONS[model]} {operator} {sql_string(boundary.isoformat())}")
        if model == "events":
            filters.append("events.is_capture_event")
        if model == "sessions":
            columns = "actor_id as distinct_id, coalesce(person_id, actor_id) as identity_id, session_id, 'Session' as event, session_start_at as created_at"
            deduplicate = ""
        else:
            columns = "distinct_id, identity_id, session_id, event_type as event, event_time as created_at"
            deduplicate = (
                " qualify row_number() over (partition by identity_id order by event_time desc, uuid) = 1"
                if metric["ref"] == "events.unique_users"
                else ""
            )
        where = " where " + " and ".join(filters) if filters else ""
        limit = clamp_int(query.get("limit"), default=50, low=1, high=500)
        result = self.layer.adapter.raw_connection.execute(
            f"select {columns} from ({source}) as {model}{where}{deduplicate} "
            f"order by created_at desc, distinct_id, session_id limit {limit + 1}"
        ).fetchall()
        rows = [
            {
                "distinct_id": distinct_id,
                "identity_id": identity_id,
                "session_id": session_id,
                "event": event,
                "created_at": ts.replace(tzinfo=timezone.utc).isoformat(),
            }
            for distinct_id, identity_id, session_id, event, ts in result[:limit]
        ]
        return {"contributors": rows, "has_more": len(result) > limit}

    def _run_panel(
        self,
        *,
        panel: str,
        query: dict[str, Any],
        top_limit: int,
        metric: dict[str, Any],
        dimension: dict[str, Any],
        granularity: str,
        events_filters: list[str],
        pageviews_filters: list[str],
        sessions_filters: list[str],
        focus_filters: list[str],
    ) -> dict[str, Any]:
        response = self._empty_response(metric, dimension, granularity)

        if panel == "summary":
            events_summary = self._one(
                metrics=["events.capture_events", "events.unique_users"],
                filters=events_filters,
                skip_default_time_dimensions=True,
            )
            pageviews_summary = self._one(
                metrics=["pageviews.pageviews"],
                filters=pageviews_filters,
                skip_default_time_dimensions=True,
            )
            sessions_summary = self._one(
                metrics=["sessions.session_count", "sessions.average_session_seconds"],
                filters=sessions_filters,
                skip_default_time_dimensions=True,
            )
            response["summary"] = [
                count_metric("Events", to_int(events_summary.get("capture_events")), "events", "capture_events"),
                count_metric("Pageviews", to_int(pageviews_summary.get("pageviews")), "pageviews", "pageviews"),
                count_metric("Users", to_int(events_summary.get("unique_users")), "events", "unique_users"),
                count_metric("SDK sessions", to_int(sessions_summary.get("session_count")), "sessions", "session_count"),
                seconds_metric(
                    "Avg session",
                    to_float(sessions_summary.get("average_session_seconds")),
                    "sessions",
                    "average_session_seconds",
                ),
            ]
            return response

        if panel == "series":
            focus_time_dimension = TIME_DIMENSIONS[metric["model"]]
            focus_bucket_ref = f"{metric['model']}.{focus_time_dimension}__{granularity}"
            context_series_rows = [] if query.get("panel") == "saved_result" else self._rows(
                metrics=[
                    "events.capture_events",
                    "events.pageviews",
                    "events.unique_sessions",
                    "events.snapshot_events",
                ],
                dimensions=[f"events.event_time__{granularity}"],
                filters=events_filters,
                order_by=[f"events.event_time__{granularity}"],
            )
            focus_series_rows = self._rows(
                metrics=[metric["ref"]],
                dimensions=[focus_bucket_ref],
                filters=focus_filters,
                order_by=[focus_bucket_ref],
            )
            response["series"] = series_points(
                context_series_rows,
                focus_series_rows,
                focus_time_dimension,
                granularity,
                metric["metric"],
                utc_timestamp(query.get("date_from")), utc_timestamp(query.get("date_to")),
            )
            return response

        if panel == "focus_breakdown":
            # Interactive breakdowns show alternate filters. A shared query can
            # disclose only values within the original saved selection.
            if query.get("panel") != "saved_result":
                focus_filters = self._filters_for(metric["model"], query, exclude_dimension_ref=dimension["ref"])
            focus_breakdown_filters = [*focus_filters, f"{dimension['ref']} is not null"]
            focus_breakdown_rows = self._rows(
                metrics=[metric["ref"]],
                dimensions=[dimension["ref"]],
                filters=focus_breakdown_filters,
                order_by=[f"{metric['ref']} DESC"],
                limit=top_limit,
                skip_default_time_dimensions=True,
            )
            focus_breakdown_total = self._metric_total(
                metric["ref"],
                metric["metric"],
                focus_breakdown_filters,
            )
            response["breakdowns"] = [
                breakdown(
                    dimension["title"],
                    dimension["model"],
                    dimension["dimension"],
                    metric["ref"],
                    focus_breakdown_rows,
                    dimension["dimension"],
                    metric["metric"],
                    focus_breakdown_total,
                )
            ]
            return response

        leaderboard = self._leaderboard_panel(panel, query, top_limit, metric)
        if leaderboard:
            response["breakdowns"] = [leaderboard]
        return response

    def _leaderboard_panel(
        self,
        panel: str,
        query: dict[str, Any],
        top_limit: int,
        metric: dict[str, Any],
    ) -> dict[str, Any] | None:
        dimension_ref = PANEL_DIMENSIONS.get(panel, {}).get(metric["model"])
        if not dimension_ref:
            return None
        dimension_defn = DIMENSIONS[dimension_ref]
        filters = [
            *self._filters_for(metric["model"], query, exclude_dimension_ref=dimension_ref),
            f"{dimension_ref} is not null",
        ]
        rows = self._rows(
            metrics=[metric["ref"]],
            dimensions=[dimension_ref],
            filters=filters,
            order_by=[f"{metric['ref']} DESC"],
            limit=top_limit,
            skip_default_time_dimensions=True,
        )
        total = self._metric_total(metric["ref"], metric["metric"], filters)
        return breakdown(
            dimension_defn["title"],
            dimension_defn["model"],
            dimension_defn["dimension"],
            metric["ref"],
            rows,
            dimension_defn["dimension"],
            metric["metric"],
            total,
        )

    @staticmethod
    def _empty_response(metric: dict[str, Any], dimension: dict[str, Any], granularity: str) -> dict[str, Any]:
        return {
            "focus": {
                "metric": metric["ref"],
                "metric_label": metric["label"],
                "dimension": dimension["ref"],
                "dimension_label": dimension["label"],
                "granularity": granularity,
            },
            "summary": [],
            "series": [],
            "breakdowns": [],
        }

    def _connect_iceberg(self) -> None:
        con = self.layer.adapter.raw_connection
        con.execute("INSTALL httpfs")
        con.execute("INSTALL iceberg")
        con.execute("LOAD httpfs")
        con.execute("LOAD iceberg")
        con.execute("CREATE OR REPLACE SECRET r2_catalog_secret (TYPE ICEBERG, TOKEN ?)", [self.config.token])
        con.execute(
            f"ATTACH '{self.config.warehouse_name}' AS iceberg_catalog "
            f"(TYPE ICEBERG, ENDPOINT '{self.config.catalog_endpoint}')"
        )

    def _bind_model_tables(self) -> None:
        for model in self.layer.graph.models.values():
            if model.sql:
                model.sql = (
                    model.sql.replace("{{ events_table }}", "project_events")
                    .replace("{{ persons_table }}", "project_persons")
                )

    def _rows(
        self,
        *,
        metrics: list[str],
        dimensions: list[str] | None = None,
        filters: list[str] | None = None,
        order_by: list[str] | None = None,
        limit: int | None = None,
        skip_default_time_dimensions: bool = False,
    ) -> list[dict[str, Any]]:
        use_preaggregations = self.config.preagg_enabled and self.config.preagg_refresh and not self.dynamic_source
        sql = self.generator.generate(
            metrics=metrics,
            dimensions=dimensions or [],
            filters=filters or [],
            order_by=order_by,
            limit=limit,
            skip_default_time_dimensions=skip_default_time_dimensions,
            use_preaggregations=use_preaggregations,
        )
        try:
            relation = self.layer.adapter.raw_connection.execute(sql)
        except Exception:
            if not use_preaggregations:
                raise
            fallback_sql = self.generator.generate(
                metrics=metrics,
                dimensions=dimensions or [],
                filters=filters or [],
                order_by=order_by,
                limit=limit,
                skip_default_time_dimensions=skip_default_time_dimensions,
                use_preaggregations=False,
            )
            relation = self.layer.adapter.raw_connection.execute(fallback_sql)
        columns = [column[0] for column in relation.description]
        return [dict(zip(columns, row, strict=False)) for row in relation.fetchall()]

    def _materialize_preaggregations(self) -> None:
        if not self.config.preagg_enabled or not self.config.preagg_refresh:
            return
        now = time.monotonic()
        if now < self._next_preagg_refresh_at:
            return
        con = self.layer.adapter.raw_connection
        con.execute(f"CREATE SCHEMA IF NOT EXISTS {self.config.preagg_schema}")
        full_refresh_due = self._full_preaggregation_refresh_due(con)
        for model_name, model in self.layer.graph.models.items():
            for preagg in model.pre_aggregations:
                table_name = preagg.get_table_name(model_name, schema=self.config.preagg_schema)
                source_sql = preagg.generate_materialization_sql(model)
                started = time.perf_counter()
                print(
                    f"sidemantic preagg refresh start {model_name}.{preagg.name} -> {table_name}",
                    file=sys.stderr,
                    flush=True,
                )
                refresh_mode = "full" if full_refresh_due else None
                if preagg.partition_granularity and refresh_mode is None:
                    try:
                        con.execute(f"SELECT 1 FROM {table_name} LIMIT 1")
                    except Exception:
                        # An incremental partition build only visits its update window.
                        # Bootstrap the complete history before treating older buckets
                        # as immutable on subsequent refreshes.
                        refresh_mode = "full"
                result = preagg.refresh(
                    connection=con,
                    source_sql=source_sql,
                    table_name=table_name,
                    mode=refresh_mode,
                    model=model,
                    schema=self.config.preagg_schema,
                    dialect="duckdb",
                )
                if not preagg.partition_granularity:
                    con.execute(f"ANALYZE {table_name}")
                elapsed = time.perf_counter() - started
                print(
                    "sidemantic preagg refresh done "
                    f"{model_name}.{preagg.name} rows={result.rows_inserted} "
                    f"seconds={elapsed:.2f}",
                    file=sys.stderr,
                    flush=True,
                )
        if full_refresh_due:
            self._record_full_preaggregation_refresh(con)
        self._next_preagg_refresh_at = time.monotonic() + self.config.preagg_refresh_interval_seconds

    def _full_preaggregation_refresh_due(self, con: Any) -> bool:
        state_table = f"{self.config.preagg_schema}._hogflare_refresh_state"
        con.execute(f"CREATE TABLE IF NOT EXISTS {state_table} (last_full_refresh_at TIMESTAMP)")
        row = con.execute(
            f"""
            SELECT max(last_full_refresh_at) <= cast(current_timestamp as timestamp) - (? * INTERVAL '1 second')
            FROM {state_table}
            """,
            [self.config.preagg_full_refresh_interval_seconds],
        ).fetchone()
        return not row or row[0] is None or bool(row[0])

    def _record_full_preaggregation_refresh(self, con: Any) -> None:
        state_table = f"{self.config.preagg_schema}._hogflare_refresh_state"
        con.execute(f"DELETE FROM {state_table}")
        con.execute(
            f"INSERT INTO {state_table} VALUES (cast(current_timestamp as timestamp))"
        )

    def _one(self, **kwargs: Any) -> dict[str, Any]:
        rows = self._rows(**kwargs)
        return rows[0] if rows else {}

    def _metric_total(self, metric_ref: str, value_key: str, filters: list[str]) -> float:
        return to_float(
            self._one(
                metrics=[metric_ref],
                filters=filters,
                skip_default_time_dimensions=True,
            ).get(value_key)
        )

    def _filters_for(
        self,
        model: str,
        query: dict[str, Any],
        *,
        exclude_dimension_ref: str | None = None,
    ) -> list[str]:
        fields = {
            "events": {
                "distinct_id": "distinct_id",
                "session_id": "session_id",
                "event_name": "event_type",
                "url": "current_url",
                "time": "event_time",
            },
            "pageviews": {
                "distinct_id": "actor_id",
                "session_id": "session_id",
                "event_name": "event_type",
                "url": "current_url",
                "time": "event_time",
            },
            "sessions": {
                "session_id": "session_id",
                "time": "session_start_at",
            },
        }[model]
        filters: list[str] = []

        for query_key in ("distinct_id", "session_id", "event_name"):
            value = clean(query.get(query_key))
            field = fields.get(query_key)
            if value and field:
                filters.append(f"{model}.{field} = {sql_string(value)}")

        url = clean(query.get("url"))
        if url and fields.get("url"):
            filters.append(f"contains(lower({model}.{fields['url']}), {sql_string(url.lower())})")

        date_from = utc_timestamp(query.get("date_from"))
        if date_from:
            filters.append(f"{model}.{fields['time']} >= {sql_string(date_from.isoformat())}")
        date_to = utc_timestamp(query.get("date_to"))
        if date_to:
            filters.append(f"{model}.{fields['time']} < {sql_string(date_to.isoformat())}")

        filters.extend(semantic_filters_for(model, query, exclude_dimension_ref=exclude_dimension_ref))
        return filters


def metric_def(value: Any) -> dict[str, Any]:
    ref = clean(value) or "events.capture_events"
    ref = METRIC_ALIASES.get(ref, ref)
    if ref not in QUERY_METRICS:
        raise ValueError(f"Unsupported analytics metric: {ref}")
    metric = dict(METRICS[ref])
    metric["ref"] = ref
    return metric


def dimension_def(value: Any, model: str) -> dict[str, Any]:
    ref = clean(value) or DEFAULT_DIMENSIONS[model]
    if ref not in DIMENSIONS or DIMENSIONS[ref]["model"] != model:
        ref = DEFAULT_DIMENSIONS[model]
    dimension = dict(DIMENSIONS[ref])
    dimension["ref"] = ref
    return dimension


def granularity_for(value: Any) -> str:
    granularity = clean(value) or "day"
    return granularity if granularity in GRANULARITIES else "day"


def panel_keys_for_metric(metric: dict[str, Any]) -> list[str]:
    return [
        panel
        for panel in LEADERBOARD_PANELS
        if metric["model"] in PANEL_DIMENSIONS.get(panel, {})
    ]


def semantic_filters_for(
    model: str,
    query: dict[str, Any],
    *,
    exclude_dimension_ref: str | None = None,
) -> list[str]:
    filters: list[str] = []
    for source_ref, values in semantic_filters_from_query(query).items():
        # Session dimensions describe the entire session; event dimensions describe a
        # matching event. Other models use a session-membership query in _configure_sources.
        if (model == "sessions") != (DIMENSIONS[source_ref]["model"] == "sessions"):
            continue
        if source_ref == exclude_dimension_ref:
            continue
        target_ref = dimension_ref_for_model(source_ref, model)
        if not target_ref:
            continue
        if target_ref == exclude_dimension_ref:
            continue
        target = DIMENSIONS[target_ref]
        sql_values = []
        for value in values:
            sql_value = value_sql(target, value)
            if sql_value is not None:
                sql_values.append(sql_value)
        if not sql_values:
            continue
        if len(sql_values) == 1:
            filters.append(f"{target_ref} = {sql_values[0]}")
        else:
            filters.append(f"{target_ref} in ({', '.join(sql_values)})")
    return filters


def semantic_filters_from_query(query: dict[str, Any]) -> dict[str, list[str]]:
    raw = clean(query.get("semantic_filters"))
    if not raw:
        return {}
    try:
        parsed = json.loads(raw)
    except json.JSONDecodeError:
        return {}
    if not isinstance(parsed, dict):
        return {}

    filters: dict[str, list[str]] = {}
    for ref, values in parsed.items():
        ref = clean(ref)
        if ref not in DIMENSIONS:
            continue
        value_list = values if isinstance(values, list) else [values]
        cleaned = [value for value in (clean(value) for value in value_list) if value is not None]
        if cleaned:
            filters[ref] = cleaned[:20]
    return filters


def dimension_ref_for_model(source_ref: str, model: str) -> str | None:
    source = DIMENSIONS.get(source_ref)
    if not source:
        return None
    if source["model"] == model:
        return source_ref
    source_dimension = source["dimension"]
    for ref, candidate in DIMENSIONS.items():
        if candidate["model"] == model and candidate["dimension"] == source_dimension:
            return ref
    return None


def series_points(
    context_rows: list[dict[str, Any]],
    focus_rows: list[dict[str, Any]],
    focus_time_dimension: str,
    granularity: str,
    focus_value_key: str,
    start: datetime | None,
    end: datetime | None,
) -> list[dict[str, Any]]:
    context_bucket_key = f"event_time__{granularity}"
    focus_bucket_key = f"{focus_time_dimension}__{granularity}"
    context_by_bucket = {
        date_label(row.get(context_bucket_key), granularity): row
        for row in context_rows
        if row.get(context_bucket_key) is not None
    }
    focus_by_bucket = {
        date_label(row.get(focus_bucket_key), granularity): row
        for row in focus_rows
        if row.get(focus_bucket_key) is not None
    }
    observed = sorted(set(context_by_bucket) | set(focus_by_bucket))
    start = start or (utc_timestamp(observed[0]) if observed else None)
    end = end or (utc_timestamp(observed[-1]) + timedelta(microseconds=1) if observed else None)
    buckets = []
    if start and end:
        bucket = start.replace(minute=0, second=0, microsecond=0)
        if granularity != "hour":
            bucket = bucket.replace(hour=0)
        if granularity == "week":
            bucket -= timedelta(days=bucket.weekday())
        if granularity == "month":
            bucket = bucket.replace(day=1)
        step = {"hour": timedelta(hours=1), "day": timedelta(days=1), "week": timedelta(weeks=1)}.get(
            granularity
        )
        while bucket < end:
            if len(buckets) >= 100000:
                raise ValueError("choose a coarser grain for this date range")
            buckets.append(date_label(bucket, granularity))
            bucket = bucket + step if step else (bucket.replace(day=28) + timedelta(days=4)).replace(day=1)
    return [
        {
            "bucket": bucket,
            "event_count": to_int(context_by_bucket.get(bucket, {}).get("capture_events")),
            "pageviews": to_int(context_by_bucket.get(bucket, {}).get("pageviews")),
            "session_count": to_int(context_by_bucket.get(bucket, {}).get("unique_sessions")),
            "recordings": to_int(context_by_bucket.get(bucket, {}).get("snapshot_events")),
            "focused_value": to_float(focus_by_bucket.get(bucket, {}).get(focus_value_key)),
        }
        for bucket in buckets
    ]


def same_breakdown(left: dict[str, Any], right: dict[str, Any]) -> bool:
    return (
        left.get("model") == right.get("model")
        and left.get("dimension") == right.get("dimension")
        and left.get("metric") == right.get("metric")
    )


def use_geo_hierarchy_breakdown(dimension: dict[str, Any]) -> bool:
    return dimension.get("dimension") in {"geo_country_code", "geo_region", "geo_city"}


def use_builtin_breakdown(dimension: dict[str, Any]) -> bool:
    return dimension.get("ref") in BUILTIN_BREAKDOWN_DIMENSIONS or use_geo_hierarchy_breakdown(dimension)


def breakdown(
    title: str,
    model: str,
    dimension: str,
    metric: str,
    rows: list[dict[str, Any]],
    label_key: str,
    value_key: str,
    total: float,
    *,
    denominator: str = "max",
) -> dict[str, Any]:
    row_values = [
        (str(row.get(label_key)), to_float(row.get(value_key)))
        for row in rows
        if row.get(label_key) is not None
    ]
    values = [value for _, value in row_values]
    percent_base = max(values, default=0.0) if denominator == "max" else total
    payload_rows = [
        {
            "label": label,
            "value": value,
            "percent": percent(value, percent_base),
        }
        for label, value in row_values
    ]
    other_value = max(0.0, total - sum(values))
    if other_value > 0.0001 and metric not in ("events.unique_users", "sessions.average_session_seconds"):
        payload_rows.append(
            {
                "label": "Others",
                "value": other_value,
                "percent": percent(other_value, percent_base),
                "is_other": True,
            }
        )
    return {
        "title": title,
        "model": model,
        "dimension": dimension,
        "metric": metric,
        "rows": payload_rows,
    }


def count_metric(label: str, value: int, model: str, metric: str) -> dict[str, Any]:
    return {
        "label": label,
        "value": float(value),
        "display_value": format_count(value),
        "model": model,
        "metric": metric,
        "semantic_ref": f"{model}.{metric}",
    }


def seconds_metric(label: str, value: float, model: str, metric: str) -> dict[str, Any]:
    return {
        "label": label,
        "value": value,
        "display_value": f"{value:.1f}s",
        "model": model,
        "metric": metric,
        "semantic_ref": f"{model}.{metric}",
    }


def infer_persons_table(events_table: str) -> str:
    replacements = [
        ("hogflare_events_v3", "hogflare_persons_v2"),
        ("hogflare_events", "hogflare_persons"),
        ("events", "persons"),
    ]
    for needle, replacement in replacements:
        if needle in events_table:
            return events_table.replace(needle, replacement)
    return "default.hogflare_persons_v2"


def clean(value: Any) -> str | None:
    if value is None:
        return None
    value = str(value).strip()
    return value or None


def sql_string(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def property_expression(key: str) -> str:
    if not isinstance(key, str) or not key or "\x00" in key:
        raise ValueError("expected a nonempty event property name")
    # JSON Pointer treats periods, brackets and quotes as part of the property name.
    pointer = "/" + key.replace("~", "~0").replace("/", "~1")
    return f"json_extract_string(properties, {sql_string(pointer)})"


def utc_timestamp(value: Any) -> datetime | None:
    if not value:
        return None
    parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    if parsed.tzinfo:
        parsed = parsed.astimezone(timezone.utc).replace(tzinfo=None)
    return parsed


def value_sql(dimension: dict[str, Any], value: str) -> str | None:
    normalized = clean(value)
    if normalized is None:
        return None
    if dimension.get("type") == "numeric":
        return normalized if NUMERIC_LITERAL_RE.match(normalized) else None
    return sql_string(normalized)


def to_int(value: Any) -> int:
    return int(value or 0)


def to_float(value: Any) -> float:
    return float(value or 0)


def percent(value: float, total: float) -> float:
    return 0.0 if total == 0 else (value / total) * 100.0


def format_count(value: int) -> str:
    return f"{value:,}"


def date_label(value: Any, granularity: str = "day") -> str:
    if isinstance(value, datetime):
        if value.tzinfo is not None:
            value = value.astimezone(timezone.utc).replace(tzinfo=None)
        if granularity == "hour":
            return value.replace(minute=0, second=0, microsecond=0).isoformat()
        return value.date().isoformat()
    if isinstance(value, date):
        return value.isoformat()
    return str(value)


def clamp_int(value: Any, *, default: int, low: int, high: int) -> int:
    try:
        parsed = int(value)
    except (TypeError, ValueError):
        parsed = default
    return min(high, max(low, parsed))


def env_required(name: str) -> str:
    value = os.environ.get(name)
    if not value:
        raise RuntimeError(f"{name} is required")
    return value


def env_required_any(*names: str) -> str:
    for name in names:
        value = os.environ.get(name)
        if value:
            return value
    raise RuntimeError(f"{names[0]} is required")


def env_flag(name: str, *, default: bool) -> bool:
    value = clean(os.environ.get(name))
    if value is None:
        return default
    return value.lower() not in {"0", "false", "no", "off"}


if __name__ == "__main__":
    main()
