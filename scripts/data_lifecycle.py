# /// script
# requires-python = ">=3.11"
# dependencies = ["pyiceberg[pyarrow]==0.12.0"]
# ///
"""Plan, apply, and verify project retention or person erasure against an Iceberg catalog."""

from __future__ import annotations

import argparse
import fcntl
import json
import os
import subprocess
import sys
import tempfile
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path
from urllib.parse import urlsplit
from urllib.request import HTTPRedirectHandler, Request, build_opener
from uuid import uuid4

from admin_auth import admin_headers

from pyiceberg.catalog import load_catalog
from pyiceberg.expressions import (
    And,
    EqualTo,
    In,
    IsNull,
    LessThan,
    NotEqualTo,
    NotIn,
    NotNull,
    Or,
)
from pyiceberg.io.pyarrow import ArrowScan
from pyiceberg.table import DataScan, FileScanTask
from pyiceberg.types import ListType, StringType, TimestampType, TimestamptzType


def now():
    return datetime.now(UTC).isoformat()


class DenyRedirect(HTTPRedirectHandler):
    """The Worker owns the operator secrets; a redirected request must not carry them."""

    def redirect_request(self, *args, **kwargs):
        return None


def live_identity(job, distinct_id, action):
    url = urlsplit(job["worker"])
    if url.scheme != "https" and not (
        url.scheme == "http" and url.hostname in {"localhost", "127.0.0.1", "::1"}
    ):
        raise ValueError("Use an HTTPS Worker origin or a loopback fixture.")
    if url.username or url.password or url.path not in {"", "/"} or url.query or url.fragment:
        raise ValueError("Expected a bare Worker origin.")
    auth = admin_headers()
    if not auth:
        raise ValueError("Configure an Access publisher service token or a reviewer password.")
    body = {key: job[key] for key in ("project", "person_id")}
    body.update(action=action, distinct_id=distinct_id)
    req = Request(
        f"{url.scheme}://{url.netloc}/internal/lifecycle/identity",
        data=json.dumps(body).encode(),
        headers={
            "Content-Type": "application/json",
            **auth,
            "x-hogflare-lifecycle-token": os.environ["HOGFLARE_LIFECYCLE_TOKEN"],
        },
    )
    with build_opener(DenyRedirect()).open(req, timeout=45) as response:
        return json.load(response)


def live_aliases(job, known):
    pending = list(known)
    examined = set()
    canonicals = set()
    present = set()
    while pending:
        name = pending.pop()
        if name in examined:
            continue
        examined.add(name)
        result = live_identity(job, name, "inspect")
        if result["present"]:
            present.add(name)
            canonical = result["canonical_id"]
            if not canonical or not all(isinstance(i, str) and i for i in result["aliases"]):
                raise ValueError("Invalid live identity proof")
            canonicals.add(canonical)
            pending.extend([canonical, *result["aliases"]])
    if len(canonicals) > 1:
        raise ValueError("Aliases resolve to separate live persons; reconcile before erasing.")
    return examined, present, next(iter(canonicals), None)


def cache_path(project):
    # Use the bridge's actual project/source partition, including the service's env overrides.
    # A stopped query process is required before removing its disposable DuckDB and WAL.
    bridge = Path(__file__).with_name("product_analytics_sidemantic.py")
    result = subprocess.run(
        [sys.executable, str(bridge), "--cache-path"],
        env={**os.environ, "POSTHOG_API_KEY": project},
        check=True,
        text=True,
        capture_output=True,
    )
    path = Path(result.stdout.strip())
    if not path.is_absolute() or path.suffix != ".duckdb" or path.is_symlink():
        raise ValueError("Bridge returned an unexpected cache location")
    if str(path.resolve()) == str(Path(os.environ.get("HOGFLARE_ANALYTICS_LOCAL_DATABASE", ".")).resolve()):
        raise ValueError("Analytics source and cache must be separate files")
    return path


def warehouse(job):
    if not job["project"] or os.environ.get("POSTHOG_API_KEY") != job["project"]:
        raise ValueError("POSTHOG_API_KEY must match the job project")
    catalog = load_catalog(job["catalog"])
    if urlsplit(catalog.properties.get("uri", "")).hostname == "catalog.cloudflarestorage.com":
        account = os.getenv("HOGFLARE_ANALYTICS_ACCOUNT_ID") or os.environ["HOGFLARE_REPLAY_ACCOUNT_ID"]
        bucket = os.getenv("HOGFLARE_ANALYTICS_BUCKET") or os.environ["HOGFLARE_REPLAY_BUCKET"]
        expected = f"https://catalog.cloudflarestorage.com/{account}/{bucket}"
        if catalog.properties["uri"].rstrip("/") != expected:
            raise ValueError("Analytics and lifecycle use different Cloudflare warehouses")
    tables = {name: catalog.load_table(job["tables"][name]) for name in ("events", "persons")}
    if tables["events"].metadata.table_uuid == tables["persons"].metadata.table_uuid:
        raise ValueError("Expected two independent Hogflare tables")
    required = {
        "events": ["uuid", "api_key", "distinct_id", "person_id", "event", "created_at"],
        "persons": ["uuid", "api_key", "person_id", "canonical_distinct_id", "distinct_ids", "updated_at"],
    }
    for name, table in tables.items():
        for column in required[name]:
            kind = table.schema().find_type(column)
            if column in {"created_at", "updated_at"}:
                valid = isinstance(kind, (TimestampType, TimestamptzType))
            elif column == "distinct_ids":
                valid = isinstance(kind, ListType) and isinstance(kind.element_type, StringType)
            else:
                valid = isinstance(kind, StringType)
            if not valid:
                raise ValueError(f"Unexpected Hogflare field type for {name}.{column}: {kind}")
        current = str(table.metadata.table_uuid)
        if job["table_ids"].setdefault(name, current) != current:
            raise ValueError(f"Catalog table identity has changed: {name}")
    return tables


def person_scope(job, tables):
    # Retention may already have removed a profile from the current version. Historical
    # data can still establish aliases for anonymous events in retained Parquet files.
    project = EqualTo("api_key", job["project"])
    owner = EqualTo("person_id", job["person_id"])
    warehouse_aliases = set()
    identity_fields = ("canonical_distinct_id", "distinct_ids")
    for _, batch in retained_batches(tables["persons"], And(project, owner), identity_fields):
        for row in batch.to_pylist():
            warehouse_aliases.add(row["canonical_distinct_id"])
            warehouse_aliases.update(row["distinct_ids"])
    aliases = warehouse_aliases.union(job.get("aliases", ()))
    if not aliases:
        raise ValueError(
            "No warehouse person proof; supply a known live or warehouse distinct ID with --distinct-id"
        )
    aliases, present, canonical = live_aliases(job, aliases)
    candidates = In("distinct_id", aliases)
    conflicting = And(project, candidates, NotNull("person_id"), NotEqualTo("person_id", job["person_id"]))
    if next(retained_batches(tables["events"], conflicting, ("uuid",), limit=1), None) is not None:
        raise ValueError(
            "Distinct ID has events attributed to another person; reconcile identity before erasing."
        )
    other_owners = And(project, NotEqualTo("person_id", job["person_id"]))
    for _, batch in retained_batches(tables["persons"], other_owners, identity_fields):
        if any(
            row["canonical_distinct_id"] in aliases or aliases.intersection(row["distinct_ids"])
            for row in batch.to_pylist()
        ):
            raise ValueError(
                "Distinct ID occurs in another person's snapshot; manual identity reconciliation is required."
            )
    if not job.get("proved") and not present and not warehouse_aliases:
        raise ValueError("No warehouse or live record proves the requested person ID")
    # An operator-supplied alias must be independently tied to the person before matching anonymous rows.
    supplied = job.get("starting_alias")
    if supplied and not job.get("proved") and supplied not in present and supplied not in warehouse_aliases:
        raise ValueError("Supplied distinct ID has no identity link to the requested person ID")
    return aliases, present, canonical


def filters(job, *, unassigned=False):
    project = (
        Or(IsNull("api_key"), EqualTo("api_key", ""))
        if unassigned
        else And(NotNull("api_key"), EqualTo("api_key", job["project"]))
    )
    if job["action"] == "retention":
        cutoff = datetime.fromisoformat(job["cutoff"])
        return {
            n: And(project, LessThan(ts, cutoff))
            for n, ts in (("events", "created_at"), ("persons", "updated_at"))
        }
    # Use two-valued ownership predicates. Null person IDs must be retained when a
    # copy-on-write delete computes the complement for unselected group/system rows.
    owner = And(NotNull("person_id"), EqualTo("person_id", job["person_id"]))
    anonymous = And(
        IsNull("person_id"),
        In("distinct_id", job["aliases"]),
        NotIn("event", ["$groupidentify", "$error_issue_status"]),
    )
    return {"events": And(project, Or(owner, anonymous)), "persons": And(project, owner)}


def retained_batches(table, predicate, fields, limit=None):
    """Read matching rows once per physical data file, even behind a position delete."""
    examined = set()
    for snapshot in table.snapshots():
        scan = table.scan(snapshot_id=snapshot.snapshot_id, row_filter=predicate, selected_fields=fields)
        reader = ArrowScan(table.metadata, table.io, scan.projection(), predicate, limit=limit)
        for task in scan.plan_files():
            location = task.file.file_path
            if location in examined:
                continue
            examined.add(location)
            raw_task = FileScanTask(task.file, residual=task.residual)
            for batch in reader.to_record_batches([raw_task]):
                if batch.num_rows:
                    yield location, batch


def scan_files(job, tables, predicates):
    for name, table in tables.items():
        found = {location for location, _ in retained_batches(table, predicates[name], ("uuid",), limit=1)}
        job["data_files"][name] = sorted(set(job["data_files"].get(name, [])) | found)


def check_cache_target(job):
    path = cache_path(job["project"])
    if str(path) != job["cache"]:
        raise ValueError(
            "Analytics source/project cache changed since plan; use the original service configuration."
        )
    return path


@contextmanager
def offline_cache(path):
    """DuckDB uses POSIX advisory locks; never unlink a file with an active writer."""
    try:
        fd = os.open(path, os.O_RDWR | os.O_NOFOLLOW)
    except FileNotFoundError:
        yield
        return
    with os.fdopen(fd, "rb+") as db:
        try:
            fcntl.lockf(db, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as error:
            raise ValueError("Stop the analytics query tier before applying a lifecycle job") from error
        yield


def current_rows(tables, predicates):
    return {name: table.refresh().scan(row_filter=predicates[name]).count() for name, table in tables.items()}


def delete_exact(table, predicate, job_id):
    expected = table.scan(row_filter=predicate).count()
    if not expected:
        return
    previous = table.scan().count()
    with table.transaction() as transaction:
        transaction.delete(predicate, snapshot_properties={"hogflare-lifecycle-job": job_id})
        staged = transaction.table_metadata
        kept = DataScan(table_metadata=staged, io=table.io).count()
        left = DataScan(table_metadata=staged, io=table.io, row_filter=predicate).count()
        if left or kept != previous - expected:
            raise ValueError(
                "Staged Iceberg delete failed affected-row reconciliation; catalog commit aborted"
            )


def verify(job, tables):
    predicates = filters(job)
    rows = current_rows(tables, predicates)
    scan_files(job, tables, predicates)
    # Some older capture paths accepted rows without a project. Never assign or erase
    # those rows based on an alias alone, but keep their count visible for reconciliation.
    unassigned = current_rows(tables, filters(job, unassigned=True))
    live = []
    if job["action"] == "erase":
        _, live, _ = person_scope(job, tables)
    remaining_files = {
        name: sum(table.io.new_input(path).exists() for path in job["data_files"].get(name, []))
        for name, table in tables.items()
    }
    cache = check_cache_target(job)
    cache_present = any(p.exists() for p in (cache, Path(str(cache) + ".wal")))
    # A cache created after a successfully verified invalidation reads only retained rows.
    # Reapplying a job invalidates the cache again if new source rows require removal.
    stale_cache = cache_present and not job.get("cache_invalidated", False)
    other_caches = sum(
        os.path.lexists(path) or os.path.lexists(path + ".wal") for path in job["additional_caches"]
    )
    logical = (
        not any(rows.values())
        and not any(unassigned.values())
        and not live
        and not stale_cache
        and not other_caches
    )
    state = (
        "logical_pending" if not logical else "files_pending" if any(remaining_files.values()) else "verified"
    )
    return {
        "state": state,
        "remaining_rows": rows,
        "live_objects": len(live),
        "stale_cache_present": stale_cache,
        "rows_requiring_project_attribution": unassigned,
        "remaining_additional_caches": other_caches,
        "remaining_catalog_data_files": remaining_files,
    }


@contextmanager
def exclusive_job(path):
    lock = path.with_name(path.name + ".lock")
    fd = os.open(lock, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
    with os.fdopen(fd, "w") as handle:
        fcntl.flock(handle, fcntl.LOCK_EX)
        yield


def save(path, job, phase, **evidence):
    job["history"].append({"time": now(), "phase": phase, **evidence})
    with tempfile.NamedTemporaryFile("w", dir=path.parent, delete=False) as tmp:
        json.dump(job, tmp, separators=(",", ":"))
        tmp.flush()
        os.fsync(tmp.fileno())
    os.replace(tmp.name, path)
    directory = os.open(path.parent, os.O_RDONLY)
    try:
        os.fsync(directory)
    finally:
        os.close(directory)


def plan(args, path):
    if path.exists() or path.is_symlink():
        raise ValueError("Journal already exists; resume it or choose a new job file.")
    job = {
        "id": str(uuid4()),
        "version": 1,
        "project": args.project,
        "catalog": args.catalog,
        "tables": {"events": args.events, "persons": args.persons},
        "table_ids": {},
        "history": [],
        "data_files": {},
        "cache": str(cache_path(args.project)),
        "action": args.mode,
    }
    others = {str(p.absolute()) for p in args.check_cache_file}
    legacy = os.getenv("HOGFLARE_ANALYTICS_PREAGG_DATABASE")
    if not legacy:
        account = os.getenv("HOGFLARE_ANALYTICS_ACCOUNT_ID") or os.getenv("HOGFLARE_REPLAY_ACCOUNT_ID")
        bucket = os.getenv("HOGFLARE_ANALYTICS_BUCKET") or os.getenv("HOGFLARE_REPLAY_BUCKET")
        if account and bucket:
            legacy = f"/tmp/hogflare-analytics-{account}-{bucket}.duckdb"
    if legacy:
        others.add(str(Path(legacy).absolute()))
    others.discard(job["cache"])
    job["additional_caches"] = sorted(others)
    if args.mode == "retention":
        if args.days < 1:
            raise ValueError("Retention must be at least one day")
        job["cutoff"] = (datetime.now(UTC) - timedelta(days=args.days)).isoformat()
    tables = warehouse(job)
    if args.mode == "erase":
        if not args.person_id.strip() or len(args.person_id.encode()) > 4096:
            raise ValueError("Expected a nonempty person ID of at most 4096 bytes.")
        job.update(
            person_id=args.person_id,
            worker=args.worker,
            starting_alias=args.distinct_id,
            aliases=[args.distinct_id] if args.distinct_id else [],
        )
        aliases, _, _ = person_scope(job, tables)
        job.update(aliases=sorted(aliases), proved=True)
    predicates = filters(job)
    counts = current_rows(tables, predicates)
    scan_files(job, tables, predicates)
    job["planned_rows"] = counts
    save(path, job, "planned", rows=counts)
    return {"state": "planned", "job": job["id"], "rows": counts}


def apply(job, path):
    tables = warehouse(job)
    cache = check_cache_target(job)
    with offline_cache(cache):
        return apply_offline(job, path, tables, cache)


def apply_offline(job, path, tables, cache):
    live = []
    if job["action"] == "erase":
        aliases, present, canonical = person_scope(job, tables)
        if aliases != set(job["aliases"]):
            raise ValueError("New aliases appeared since planning; create a fresh plan.")
        live = sorted(present, key=lambda alias: (alias == canonical, alias))
    predicates = filters(job)
    # Persist every file *before* its delete transaction, including late writes since dry run.
    scan_files(job, tables, predicates)
    job["cache_invalidated"] = False
    save(path, job, "apply_started")
    for name, table in tables.items():
        delete_exact(table, predicates[name], job["id"])
        remaining = table.refresh().scan(row_filter=predicates[name]).count()
        snapshot = table.current_snapshot()
        save(
            path,
            job,
            f"{name}_transaction",
            remaining=remaining,
            snapshot_id=snapshot.snapshot_id if snapshot else None,
        )
    for alias in live:
        live_identity(job, alias, "erase")
    save(path, job, "live_processed", objects=len(live))
    for candidate in (cache, Path(str(cache) + ".wal")):
        if candidate.is_symlink():
            raise ValueError("Refusing a symbolic-link cache")
        candidate.unlink(missing_ok=True)
    job["cache_invalidated"] = True
    save(path, job, "cache_invalidated")
    result = verify(job, tables)
    save(path, job, result["state"], verification=result)
    return result


def parser():
    result = argparse.ArgumentParser(description=__doc__)
    commands = result.add_subparsers(dest="command", required=True)
    dry = commands.add_parser("plan")
    dry.add_argument("--journal", required=True, type=Path)
    dry.add_argument("--project", required=True)
    dry.add_argument("--catalog", required=True)
    dry.add_argument("--events", default="default.hogflare_events")
    dry.add_argument("--persons", default="default.hogflare_persons")
    dry.add_argument(
        "--check-cache-file",
        type=Path,
        action="append",
        default=[],
        help="Additional replica or legacy cache that the operator must invalidate separately.",
    )
    modes = dry.add_subparsers(dest="mode", required=True)
    person = modes.add_parser("erase")
    person.add_argument("--worker", required=True)
    person.add_argument("--person-id", required=True)
    person.add_argument("--distinct-id")
    retention = modes.add_parser("retention")
    retention.add_argument("--days", required=True, type=int)
    write = commands.add_parser("apply")
    write.add_argument("--journal", required=True, type=Path)
    write.add_argument("--confirm-job", required=True)
    confirm = commands.add_parser("verify")
    confirm.add_argument("--journal", required=True, type=Path)
    receipt = commands.add_parser(
        "receipt", help="Print the audit history without person identifiers or storage paths."
    )
    receipt.add_argument("--journal", required=True, type=Path)
    return result


def main():
    args = parser().parse_args()
    path = args.journal
    with exclusive_job(path):
        if args.command == "plan":
            result = plan(args, path)
        else:
            with path.open() as handle:
                job = json.load(handle)
            if job["version"] != 1:
                raise ValueError("Unsupported journal format")
            if args.command == "receipt":
                # History contains phase, time, counts, snapshot IDs and the last verification only.
                print(json.dumps({key: job[key] for key in ("id", "action", "table_ids", "history")}))
                return 0
            if args.command == "apply":
                if args.confirm_job != job["id"]:
                    raise ValueError("Job confirmation does not match")
                result = apply(job, path)
            else:
                result = verify(job, warehouse(job))
                save(path, job, result["state"], verification=result)
        print(json.dumps(result))
    return 0 if result["state"] in {"planned", "verified"} else 2


if __name__ == "__main__":
    sys.exit(main())
