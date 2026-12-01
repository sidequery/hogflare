"""Project-scoped JavaScript source maps for the native Hogflare query service."""

from __future__ import annotations

from contextlib import closing
import hashlib
import json
import os
from pathlib import Path
import sqlite3


BASE64_DIGITS = {char: i for i, char in enumerate(
    "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/"
)}
MAX_UPLOAD_BYTES = 8 * 1024 * 1024
MAX_CONTEXT_LINE = 1000

SCHEMA = """
create table if not exists artifacts (
    id integer primary key, release text not null, filename text not null, digest blob not null,
    unique (release, filename)
);
create table if not exists sources (
    artifact integer not null, source integer not null, filename text, content text,
    primary key (artifact, source)
) without rowid;
create table if not exists positions (
    artifact integer not null, line integer not null, col integer not null,
    source integer, original_line integer, original_col integer, name text,
    primary key (artifact, line, col)
) without rowid;
"""


def _database(project: str) -> Path:
    # A project token or artifact name must never become a filesystem path.
    scope = hashlib.sha256(project.encode()).hexdigest()
    return Path(os.environ.get("HOGFLARE_SOURCEMAPS_DIR", ".hogflare/sourcemaps")) / f"{scope}.sqlite3"


def _field(data: dict, key: str) -> str:
    value = data.get(key)
    if not isinstance(value, str) or not value.strip() or len(value) > 4096:
        raise ValueError(f"{key} must be a nonempty string of at most 4096 characters")
    return value


def _vlqs(segment: str) -> list[int]:
    values = []
    value = shift = 0
    for char in segment:
        digit = BASE64_DIGITS.get(char)
        if digit is None or shift > 30:
            raise ValueError("Invalid source map VLQ")
        value |= (digit & 31) << shift
        if digit & 32:
            shift += 5
            continue
        if value > 0xFFFFFFFF:
            raise ValueError("Source map VLQ exceeds 32 bits")
        delta = -(value >> 1) if value & 1 else value >> 1
        values.append(-(1 << 31) if value == 1 else delta)
        value = shift = 0
    if shift or len(values) not in (1, 4, 5):
        raise ValueError("Invalid source map segment")
    return values


def _positions(mappings: str, names: list, source_count: int):
    source = original_line = original_col = name = 0
    for line, encoded_line in enumerate(mappings.split(";")):
        col = 0
        if not encoded_line:
            continue
        for segment in encoded_line.split(","):
            fields = _vlqs(segment)
            col += fields[0]
            if col < 0:
                raise ValueError("Invalid generated source position")
            if len(fields) == 1:
                # An explicit unmapped segment ends the preceding mapped range.
                yield line, col, None, None, None, None
                continue
            source += fields[1]
            original_line += fields[2]
            original_col += fields[3]
            if not 0 <= source < source_count or min(original_line, original_col) < 0:
                raise ValueError("Invalid original source position")
            symbol = None
            if len(fields) == 5:
                name += fields[4]
                if not 0 <= name < len(names):
                    raise ValueError("Invalid source map name index")
                symbol = names[name]
            yield line, col, source, original_line, original_col, symbol


def _install(db, artifact: int, source_map: dict, line=0, col=0, stop=None, depth=0) -> None:
    if not isinstance(source_map, dict) or source_map.get("version") != 3 or depth > 16:
        raise ValueError("Expected a version 3 source map")
    if "sections" in source_map:
        sections = source_map["sections"]
        if not isinstance(sections, list) or "mappings" in source_map:
            raise ValueError("Invalid indexed source map")
        ordered = []
        for section in sections:
            if not isinstance(section, dict) or not isinstance(section.get("offset"), dict) or "map" not in section:
                raise ValueError("Indexed maps must embed each section's map")
            row, column = (section["offset"].get(k) for k in ("line", "column"))
            if type(row) is not int or type(column) is not int or min(row, column) < 0 or max(row, column) > 0xFFFFFFFF:
                raise ValueError("Invalid source map section offset")
            start = line + row, column + (col if row == 0 else 0)
            if (ordered and start <= ordered[-1][0]) or (stop and start >= stop):
                raise ValueError("Overlapping source map sections")
            ordered.append((start, section["map"]))
        for index, (start, nested) in enumerate(ordered):
            # A section may start with an unmapped prefix on the same generated line.
            db.execute("insert or replace into positions values (?, ?, ?, null, null, null, null)", (artifact, *start))
            end = ordered[index + 1][0] if index + 1 < len(ordered) else stop
            _install(db, artifact, nested, *start, end, depth + 1)
        return

    sources = source_map.get("sources")
    names = source_map.get("names", [])
    contents = source_map.get("sourcesContent") or []
    root = source_map.get("sourceRoot") or ""
    mappings = source_map.get("mappings")
    if not isinstance(mappings, str) or not isinstance(root, str):
        raise ValueError("Invalid source map mappings or sourceRoot")
    for array, allowed in ((sources, (str, type(None))), (contents, (str, type(None))), (names, (str,))):
        if not isinstance(array, list) or not all(isinstance(item, allowed) for item in array):
            raise ValueError("Invalid source map source or name list")

    source_base = db.execute(
        "select coalesce(max(source) + 1, 0) from sources where artifact = ?", (artifact,)
    ).fetchone()[0]
    prefix = root if root.endswith("/") or not root else root + "/"
    for i, filename in enumerate(sources):
        db.execute("insert into sources values (?, ?, ?, ?)", (
            artifact, source_base + i, prefix + filename if filename is not None else None,
            contents[i] if i < len(contents) else None,
        ))

    def rows():
        for row, column, src, original_row, original_column, symbol in _positions(mappings, names, len(sources)):
            generated = line + row, column + (col if row == 0 else 0)
            if stop and generated >= stop:
                raise ValueError("Source map section exceeds next section's offset")
            yield artifact, *generated, None if src is None else source_base + src, original_row, original_column, symbol

    db.executemany("insert or replace into positions values (?, ?, ?, ?, ?, ?, ?)", rows())


def upload_query(query: dict) -> dict:
    """Called after the query tier has bound api_key to the authenticated project."""
    try:
        project, release, filename = (_field(query, k) for k in ("api_key", "release", "filename"))
        source_map = query.get("source_map")
        raw = json.dumps(source_map, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode()
        if len(raw) > MAX_UPLOAD_BYTES:
            return {"status": 413, "error": "Source map exceeds 8 MiB"}
        digest = hashlib.sha256(raw).digest()
        path = _database(project)
        path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        with closing(sqlite3.connect(path, timeout=30)) as db:
            db.execute("pragma journal_mode = wal")
            db.executescript(SCHEMA)
            with db:
                db.execute("begin immediate")
                existing = db.execute("select digest from artifacts where release=? and filename=?", (release, filename)).fetchone()
                if existing and existing[0] != digest:
                    return {"status": 409, "error": "A different source map already exists for this release and filename"}
                if not existing:
                    artifact = db.execute(
                        "insert into artifacts(release, filename, digest) values (?, ?, ?)", (release, filename, digest)
                    ).lastrowid
                    _install(db, artifact, source_map)
        return {"uploaded": not bool(existing), "release": release, "filename": filename}
    except (ValueError, UnicodeError, RecursionError, OverflowError) as exc:
        return {"status": 400, "error": str(exc)}
    except (sqlite3.Error, OSError):
        return {"status": 503, "error": "Source map storage unavailable"}


LOOKUP = """
select s.filename, p.original_line, p.original_col, p.name, s.content
from artifacts a join positions p on p.artifact = a.id
left join sources s on s.artifact = a.id and s.source = p.source
where a.release = ? and a.filename = ? and p.line = ? and p.col <= ?
order by p.col desc limit 1
"""


def symbolicate(frames: list, release: str | None, project: str | None) -> list:
    """Enrich positions with one-based original coordinates. Always retain generated frames."""
    if not isinstance(project, str) or not project or not isinstance(release, str) or not release:
        return frames
    path = _database(project)
    if not path.exists():
        return frames
    result = []
    with closing(sqlite3.connect(f"{path.resolve().as_uri()}?mode=ro", uri=True, timeout=5)) as db:
        for frame in frames:
            result.append(frame)
            if not isinstance(frame, dict):
                continue
            line, col = frame.get("lineno"), frame.get("colno")
            if type(line) is not int or type(col) is not int or min(line, col) < 1 or max(line, col) > 0xFFFFFFFF:
                continue
            for filename in dict.fromkeys(v for v in (frame.get("abs_path"), frame.get("filename")) if isinstance(v, str)):
                match = db.execute(LOOKUP, (release, filename, line - 1, col - 1)).fetchone()
                if match is None:
                    continue
                source, row, column, name, content = match
                if row is not None:
                    original = {"filename": source, "lineno": row + 1, "colno": column + 1, "function": name}
                    if content is not None:
                        lines = content.splitlines()
                        if row < len(lines):
                            original["context_line"] = lines[row][:MAX_CONTEXT_LINE]
                            original["pre_context"] = [v[:MAX_CONTEXT_LINE] for v in lines[max(0, row - 3):row]]
                            original["post_context"] = [v[:MAX_CONTEXT_LINE] for v in lines[row + 1:row + 4]]
                    result[-1] = {**frame, "original": original}
                break
    return result
