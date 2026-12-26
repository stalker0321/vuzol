"""Which invocation traces a sweep deletes."""

import os
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from vuzol.ops.retention import sweep_journal_files

NOW = datetime(2026, 12, 26, 4, 30, tzinfo=UTC)
DAY = timedelta(days=1)


def _trace(root: Path, name: str, age: timedelta, size: int = 10) -> Path:
    path = root / f"{name}.1.abc.vtrace"
    path.write_bytes(b"x" * size)
    stamp = (NOW - age).timestamp()
    os.utime(path, (stamp, stamp))
    return path


def _sweep(
    root: Path, *, max_bytes: int = 1000, live: tuple[str, ...] = (), apply: bool = True
) -> tuple[int, int, int]:
    return sweep_journal_files(
        root,
        live_containers=live,
        max_age=30 * DAY,
        max_bytes=max_bytes,
        now=NOW,
        apply=apply,
    )


def _left(root: Path) -> set[str]:
    return {path.name.split(".")[0] for path in root.iterdir()}


def test_expired_traces_go_and_a_dry_run_only_counts(tmp_path: Path) -> None:
    _trace(tmp_path, "expired", 31 * DAY)
    _trace(tmp_path, "kept", 29 * DAY)
    assert _sweep(tmp_path, apply=False) == (1, 10, 0)
    assert _left(tmp_path) == {"expired", "kept"}
    assert _sweep(tmp_path) == (1, 10, 0)
    assert _left(tmp_path) == {"kept"}
    assert _sweep(tmp_path) == (0, 0, 0)


def test_the_oldest_go_first_until_the_rest_fits(tmp_path: Path) -> None:
    for days in (20, 15, 10, 5):
        _trace(tmp_path, f"d{days}", days * DAY)
    assert _sweep(tmp_path, max_bytes=20) == (2, 20, 0)
    assert _left(tmp_path) == {"d10", "d5"}


def test_fresh_and_live_traces_stay_whatever_the_size(tmp_path: Path) -> None:
    _trace(tmp_path, "vuzol-live-1", 40 * DAY, size=500)
    _trace(tmp_path, "vuzol-live-10", 40 * DAY)
    _trace(tmp_path, "fresh", timedelta(hours=47), size=500)
    assert _sweep(tmp_path, max_bytes=0, live=("vuzol-live-1",)) == (1, 10, 0)
    assert _left(tmp_path) == {"vuzol-live-1", "fresh"}


def test_only_regular_trace_files_are_touched(tmp_path: Path) -> None:
    root = tmp_path / "journal"
    root.mkdir()
    outside = _trace(tmp_path, "outside", 40 * DAY)
    (root / "link.1.abc.vtrace").symlink_to(outside)
    (root / "notes.txt").write_text("keep")
    os.utime(root / "notes.txt", (0, 0))
    assert _sweep(root) == (0, 0, 0)
    assert outside.exists() and _left(root) == {"link", "notes"}


def test_a_failed_deletion_is_counted(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    _trace(tmp_path, "expired", 31 * DAY)

    def refuse(_path: Path, missing_ok: bool = False) -> None:
        raise PermissionError

    monkeypatch.setattr(Path, "unlink", refuse)
    assert _sweep(tmp_path) == (0, 0, 1)
