"""Which quarantined files a sweep deletes."""

import os
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from vuzol.execution.paths import PathViolation
from vuzol.ops.retention import sweep_quarantine_files

NOW = datetime(2026, 12, 28, 4, 30, tzinfo=UTC)
DAY = timedelta(days=1)


def _age(path: Path, age: timedelta) -> None:
    stamp = (NOW - age).timestamp()
    os.utime(path, (stamp, stamp), follow_symlinks=False)


def _quarantined(root: Path, token: str, *, file_age: timedelta, moved: timedelta) -> Path:
    path = root / token / "orphan.bin"
    path.parent.mkdir(parents=True)
    path.write_bytes(b"x" * 10)
    _age(path, file_age)
    _age(path.parent, moved)
    return path


def _sweep(root: Path, *, apply: bool = True) -> tuple[int, int, int]:
    return sweep_quarantine_files(root, max_age=60 * DAY, now=NOW, apply=apply)


def test_expired_files_go_with_their_directory_and_a_dry_run_only_counts(tmp_path: Path) -> None:
    old = _quarantined(tmp_path, "old", file_age=61 * DAY, moved=61 * DAY)
    recent = _quarantined(tmp_path, "recent", file_age=59 * DAY, moved=59 * DAY)
    assert _sweep(tmp_path, apply=False) == (1, 10, 0)
    assert old.exists()
    assert _sweep(tmp_path) == (1, 10, 0)
    assert not old.parent.exists() and recent.exists()
    assert _sweep(tmp_path) == (0, 0, 0)


def test_an_old_file_quarantined_recently_stays(tmp_path: Path) -> None:
    path = _quarantined(tmp_path, "token", file_age=400 * DAY, moved=DAY)
    assert _sweep(tmp_path) == (0, 0, 0)
    assert path.exists()


def test_a_newer_file_keeps_its_directory(tmp_path: Path) -> None:
    old = _quarantined(tmp_path, "token", file_age=70 * DAY, moved=70 * DAY)
    newer = old.with_name("newer.bin")
    newer.write_bytes(b"y")
    _age(newer, DAY)
    _age(old.parent, 70 * DAY)
    assert _sweep(tmp_path) == (1, 10, 0)
    assert not old.exists() and newer.exists()


def test_links_are_removed_but_never_followed(tmp_path: Path) -> None:
    root, outside = tmp_path / ".quarantine", tmp_path / "outside"
    outside.mkdir()
    kept = outside / "kept.bin"
    kept.write_bytes(b"keep")
    _age(kept, 400 * DAY)
    (root / "token").mkdir(parents=True)
    links = [root / "token" / "file", root / "token" / "directory", root / "top"]
    for link, target in zip(links, (kept, outside, outside), strict=True):
        link.symlink_to(target)
        _age(link, 70 * DAY)
    _age(root / "token", 70 * DAY)
    _age(outside, 400 * DAY)
    files, _size, failed = _sweep(root)
    assert (files, failed) == (3, 0)
    assert list(root.iterdir()) == []
    assert kept.read_bytes() == b"keep"


def test_a_linked_quarantine_root_is_refused(tmp_path: Path) -> None:
    outside = tmp_path / "outside"
    path = _quarantined(outside, "token", file_age=70 * DAY, moved=70 * DAY)
    (tmp_path / ".quarantine").symlink_to(outside)
    with pytest.raises(PathViolation):
        _sweep(tmp_path / ".quarantine")
    assert path.exists()


def test_a_failed_deletion_is_counted(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    path = _quarantined(tmp_path, "token", file_age=70 * DAY, moved=70 * DAY)

    def refuse(_path: Path, missing_ok: bool = False) -> None:
        raise PermissionError

    monkeypatch.setattr(Path, "unlink", refuse)
    assert _sweep(tmp_path) == (0, 0, 1)
    assert path.exists()
