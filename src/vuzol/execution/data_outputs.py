"""What one worker run did to the project's ``/data/outputs``, as a bounded receipt.

Data work delivers files outside git. Reviewers used to see only the empty diff, so a finished
dataset was sent back for "no changes" until the worker edited a README. The receipt is
recorded by the host, read-only: names, sizes, hashes, row counts, and short excerpts of the
run's own summary and manifest files.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import sqlite3
import stat
import time
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path, PurePosixPath
from typing import Any

RECEIPT_SCHEMA = "outputs-receipt.v1"
RECEIPT_CHARS = 12_000
_SCAN_FILES = 5_000
_HASH_FILE_BYTES = 64 * 1024 * 1024
_HASH_TOTAL_BYTES = 512 * 1024 * 1024
_LISTED_FILES = 40
_PATH_CHARS = 300
_EXCERPTS = 3
_EXCERPT_CHARS = 1_500
_SQLITE_TABLES = 30
_SQLITE_SECONDS = 5.0
_TEXT_SUFFIXES = frozenset({".csv", ".jsonl", ".log", ".md", ".ndjson", ".tsv", ".txt"})
_SQLITE_SUFFIXES = frozenset({".db", ".sqlite", ".sqlite3"})
_EXCERPT_SUFFIXES = frozenset({".json", ".md", ".txt", ".yaml", ".yml"})
_EXCERPT_NAME = re.compile(
    r"summary|manifest|report|stats|readme|metrics|config|eval|results", re.IGNORECASE
)
_SQLITE_MAGIC = b"SQLite format 3\0"
# SQLite's own working files say nothing about the data; a write-ahead log can hold rows.
_IGNORED_SUFFIXES = ("-shm", "-journal")


def prepare_outputs_root(data_root: Path, project_id: str) -> Path:
    """The project's /data/outputs on this host, created and writable for its sandboxes."""
    outputs = data_root / project_id / "outputs"
    outputs.mkdir(parents=True, exist_ok=True)
    # The sandbox identity is unmapped on the host and the executor must not
    # grant per-file ACLs here, so the leaf is open; its parent stays 0750.
    outputs.chmod(0o777)
    return outputs.resolve(strict=True)


@dataclass(frozen=True, slots=True)
class OutputFile:
    size: int
    mtime_ns: int
    # Any write moves ctime and a sandbox cannot set it, so an equal identity is unchanged.
    identity: tuple[int, int, int, int]
    sha256: str | None = None
    lines: int | None = None


@dataclass(frozen=True, slots=True)
class OutputsSnapshot:
    files: Mapping[str, OutputFile] = field(default_factory=dict)
    truncated: bool = False


def snapshot_outputs(root: Path, previous: OutputsSnapshot | None = None) -> OutputsSnapshot:
    """Hash the regular files below ``root``; links and special files are never opened."""
    files: dict[str, OutputFile] = {}
    known = previous.files if previous is not None else {}
    remaining = _HASH_TOTAL_BYTES
    if not root.is_dir() or root.is_symlink():
        return OutputsSnapshot()
    for directory, subdirectories, names, descriptor in os.fwalk(root, follow_symlinks=False):
        subdirectories.sort()
        for name in sorted(names):
            if name.endswith(_IGNORED_SUFFIXES):
                continue
            try:
                info = os.stat(name, dir_fd=descriptor, follow_symlinks=False)
            except OSError:
                continue
            if not stat.S_ISREG(info.st_mode) or (name.endswith("-wal") and not info.st_size):
                continue
            if len(files) >= _SCAN_FILES:
                return OutputsSnapshot(files, truncated=True)
            path = (Path(directory) / name).relative_to(root).as_posix()
            identity = (info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns)
            seen = known.get(path)
            if seen is not None and seen.identity == identity:
                files[path] = seen
                continue
            digest: str | None = None
            lines: int | None = None
            if info.st_size <= min(_HASH_FILE_BYTES, remaining):
                remaining -= info.st_size
                digest, lines = _measure(name, descriptor)
            files[path] = OutputFile(info.st_size, info.st_mtime_ns, identity, digest, lines)
    return OutputsSnapshot(files)


def _open(name: str, directory: int | None = None) -> int:
    return os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=directory)


def _measure(name: str, directory: int) -> tuple[str | None, int | None]:
    digest = hashlib.sha256()
    lines = 0
    last = b""
    try:
        with os.fdopen(_open(name, directory), "rb") as source:
            while chunk := source.read(1024 * 1024):
                digest.update(chunk)
                lines += chunk.count(b"\n")
                last = chunk[-1:]
    except OSError:
        return None, None
    is_text = PurePosixPath(name).suffix.lower() in _TEXT_SUFFIXES
    return digest.hexdigest(), lines + (last not in {b"", b"\n"}) if is_text else None


def _change(before: OutputFile | None, after: OutputFile) -> str | None:
    if not after.size:
        # An empty file delivers nothing.
        return None
    if before is None:
        return "added"
    if before.identity == after.identity:
        return None
    if before.sha256 is not None and after.sha256 is not None:
        return "modified" if before.sha256 != after.sha256 else None
    # Copy-back from a remote node keeps whole seconds only.
    same = (before.size, before.mtime_ns // 10**9) == (after.size, after.mtime_ns // 10**9)
    return None if same else "modified"


def build_receipt(
    root: Path,
    before: OutputsSnapshot,
    after: OutputsSnapshot,
    *,
    earlier: object = None,
    redaction_patterns: tuple[str, ...] = (),
) -> dict[str, Any]:
    """The run's changes first, then the newest untouched files, within RECEIPT_CHARS.

    ``earlier`` is the receipt of a failed attempt of the same step: what it already wrote
    still counts as this step's work.
    """
    # Past the scan limit a file can look new only because the first scan stopped before it.
    changes = {
        path: change
        for path, item in after.files.items()
        if (change := _change(before.files.get(path), item)) is not None
        and not (change == "added" and before.truncated)
    }
    for path, change in _changed_entries(earlier).items():
        if path in after.files:
            changes.setdefault(path, change)
    ordered = sorted(
        after.files,
        # Among the changes the records of the work come first: a thousand samples written
        # after metrics.json must not push it off the list.
        key=lambda path: (
            path not in changes,
            path in changes and not _is_record(path),
            -after.files[path].mtime_ns,
            path,
        ),
    )
    patterns = tuple(re.compile(pattern.encode()) for pattern in redaction_patterns)
    deadline = time.monotonic() + _SQLITE_SECONDS
    excerpts = 0
    files: list[dict[str, Any]] = []
    for path in ordered[:_LISTED_FILES]:
        item = after.files[path]
        entry: dict[str, Any] = {
            "path": path if len(path) <= _PATH_CHARS else path[:_PATH_CHARS] + "…",
            "change": changes.get(path, "unchanged"),
            "size": item.size,
            "modified_at": datetime.fromtimestamp(item.mtime_ns / 10**9, UTC).isoformat(
                timespec="seconds"
            ),
        }
        if item.sha256 is not None:
            entry["sha256"] = item.sha256
        if item.lines is not None:
            entry["lines"] = item.lines
        if PurePosixPath(path).suffix.lower() in _SQLITE_SUFFIXES:
            entry["sqlite_rows"] = _sqlite_rows(root / path, deadline)
        if path in changes and excerpts < _EXCERPTS:
            excerpt = _excerpt(root / path, patterns)
            if excerpt is not None:
                entry["excerpt"] = excerpt
                excerpts += 1
        files.append(entry)
    receipt: dict[str, Any] = {
        "schema_version": RECEIPT_SCHEMA,
        "root": "/data/outputs",
        "changed": bool(changes),
        "added": sum(change == "added" for change in changes.values()),
        "modified": sum(change == "modified" for change in changes.values()),
        "removed": 0 if after.truncated else len(before.files.keys() - after.files.keys()),
        "total_files": len(after.files),
        "scan_truncated": before.truncated or after.truncated,
        "files": files,
    }
    return fit_receipt(receipt, RECEIPT_CHARS)


def fit_receipt(receipt: dict[str, Any], limit: int) -> dict[str, Any]:
    """Drop excerpts, then the least relevant files, until the receipt fits."""
    files = [dict(entry) for entry in receipt["files"]]
    fitted = {**receipt, "files": files}
    while len(json.dumps(fitted)) > limit and files:
        holder = next((entry for entry in reversed(files) if "excerpt" in entry), None)
        if holder is not None:
            del holder["excerpt"]
        else:
            files.pop()
    return fitted


def step_receipt(result: object) -> dict[str, Any] | None:
    """The well-formed receipt in a step result or payload, if there is one."""
    receipt = result.get("outputs_receipt") if isinstance(result, Mapping) else None
    if (
        not isinstance(receipt, dict)
        or receipt.get("schema_version") != RECEIPT_SCHEMA
        or not isinstance(receipt.get("files"), list)
    ):
        return None
    return receipt


def outputs_summary(receipt: object) -> dict[str, Any] | None:
    """A few lines about a receipt for the lead and the owner's card."""
    if not isinstance(receipt, dict) or receipt.get("changed") is not True:
        return None
    return {
        "added": receipt.get("added", 0),
        "modified": receipt.get("modified", 0),
        "paths": list(_changed_entries(receipt))[:6],
    }


def _changed_entries(receipt: object) -> dict[str, str]:
    files = receipt.get("files") if isinstance(receipt, Mapping) else None
    return {
        str(entry["path"]): str(entry["change"])
        for entry in (files if isinstance(files, list) else [])
        if isinstance(entry, dict) and entry.get("change") in {"added", "modified"}
    }


def _is_record(path: str) -> bool:
    name = PurePosixPath(path)
    return name.suffix.lower() in _EXCERPT_SUFFIXES | _TEXT_SUFFIXES and bool(
        _EXCERPT_NAME.search(name.name)
    )


def _excerpt(path: Path, patterns: tuple[re.Pattern[bytes], ...]) -> str | None:
    if path.suffix.lower() not in _EXCERPT_SUFFIXES or not _is_record(path.name):
        return None
    try:
        with os.fdopen(_open(str(path)), "rb") as source:
            raw = source.read(_EXCERPT_CHARS * 4)
    except OSError:
        return None
    if b"\0" in raw or any(pattern.search(raw) for pattern in patterns):
        return None
    return raw.decode("utf-8", "replace")[:_EXCERPT_CHARS]


def _sqlite_rows(path: Path, deadline: float) -> dict[str, int] | str:
    """Row counts per table. The file comes from a sandbox: opened read-only, bounded in time."""
    try:
        descriptor = _open(str(path))
    except OSError:
        return "unreadable"
    try:
        if os.read(descriptor, len(_SQLITE_MAGIC)) != _SQLITE_MAGIC:
            return "not a SQLite database"
        # The open descriptor, not the path: nothing can swap the file for a link meanwhile.
        # "immutable" also keeps SQLite from creating journal files next to the data.
        connection = sqlite3.connect(
            f"file:/proc/self/fd/{descriptor}?mode=ro&immutable=1", uri=True, timeout=0
        )
        try:
            connection.execute("PRAGMA trusted_schema=OFF")
            connection.execute("PRAGMA query_only=ON")
            connection.set_progress_handler(lambda: time.monotonic() > deadline, 10_000)
            tables = [
                str(name)
                for (name,) in connection.execute(
                    "SELECT name FROM sqlite_master WHERE type = 'table' "
                    "AND name NOT LIKE 'sqlite_%' AND sql NOT LIKE 'CREATE VIRTUAL%' "
                    "ORDER BY name LIMIT ?",
                    (_SQLITE_TABLES,),
                )
            ]
            rows: dict[str, int] = {}
            for table in tables:
                quoted = table.replace('"', '""')
                (count,) = connection.execute(f'SELECT count(*) FROM "{quoted}"').fetchone()  # noqa: S608
                rows[table[:80]] = int(count)
            return rows
        finally:
            connection.close()
    except (sqlite3.Error, OSError, ValueError):
        return "not counted"
    finally:
        os.close(descriptor)
