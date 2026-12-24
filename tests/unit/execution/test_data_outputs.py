"""The receipt of what a worker run left in /data/outputs."""

import json
import os
import sqlite3
from pathlib import Path

from vuzol.execution.data_outputs import (
    RECEIPT_CHARS,
    build_receipt,
    outputs_summary,
    snapshot_outputs,
    step_receipt,
)


def _files(receipt):
    return {entry["path"]: entry for entry in receipt["files"]}


def test_added_modified_and_untouched_files_are_told_apart(tmp_path: Path) -> None:
    (tmp_path / "old.csv").write_text("a\nb\n")
    (tmp_path / "grown.jsonl").write_text("{}\n")
    (tmp_path / "copied.csv").write_text("same\n")
    (tmp_path / "gone.txt").write_text("x")
    before = snapshot_outputs(tmp_path)

    (tmp_path / "grown.jsonl").write_text("{}\n{}\n{}")
    # A copy-back from a node rewrites identical content with another time.
    os.utime(tmp_path / "copied.csv", (1, 1))
    (tmp_path / "gone.txt").unlink()
    (tmp_path / "set").mkdir()
    (tmp_path / "set/new.txt").write_text("one\ntwo\n")
    receipt = build_receipt(tmp_path, before, snapshot_outputs(tmp_path, before))

    files = _files(receipt)
    assert {path: entry["change"] for path, entry in files.items()} == {
        "grown.jsonl": "modified",
        "set/new.txt": "added",
        "old.csv": "unchanged",
        "copied.csv": "unchanged",
    }
    assert files["grown.jsonl"]["lines"] == 3
    assert (receipt["changed"], receipt["added"], receipt["modified"], receipt["removed"]) == (
        True,
        1,
        1,
        1,
    )
    summary = outputs_summary(receipt)
    assert summary is not None and (summary["added"], summary["modified"]) == (1, 1)
    assert sorted(summary["paths"]) == ["grown.jsonl", "set/new.txt"]


def test_nothing_or_only_an_empty_file_is_no_change(tmp_path: Path) -> None:
    before = snapshot_outputs(tmp_path / "missing")
    (tmp_path / "placeholder.txt").touch()
    receipt = build_receipt(tmp_path, before, snapshot_outputs(tmp_path))
    assert receipt["changed"] is False
    assert outputs_summary(receipt) is None


def test_links_and_special_files_are_never_followed(tmp_path: Path) -> None:
    outside = tmp_path / "outside"
    outside.mkdir()
    (outside / "summary.json").write_text('{"secret": 1}')
    outputs = tmp_path / "outputs"
    outputs.mkdir()
    (outputs / "summary.json").symlink_to(outside / "summary.json")
    (outputs / "tree").symlink_to(outside, target_is_directory=True)
    os.mkfifo(outputs / "pipe")
    assert snapshot_outputs(outputs).files == {}
    (tmp_path / "alias").symlink_to(outside, target_is_directory=True)
    assert snapshot_outputs(tmp_path / "alias").files == {}


def test_database_rows_and_the_runs_own_summary_are_visible(tmp_path: Path) -> None:
    connection = sqlite3.connect(tmp_path / "tests.sqlite")
    connection.execute("CREATE TABLE cases (id INTEGER)")
    connection.executemany("INSERT INTO cases VALUES (?)", [(n,) for n in range(7)])
    connection.commit()
    connection.close()
    (tmp_path / "fake.db").write_text("not a database")
    (tmp_path / "summary.json").write_text('{"covered": 7}')
    (tmp_path / "report.md").write_text("token sk-hidden-1")
    (tmp_path / "notes.txt").write_text("plain notes")
    receipt = build_receipt(
        tmp_path,
        snapshot_outputs(tmp_path / "missing"),
        snapshot_outputs(tmp_path),
        redaction_patterns=(r"sk-[a-z]+",),
    )
    files = _files(receipt)
    assert files["tests.sqlite"]["sqlite_rows"] == {"cases": 7}
    assert files["fake.db"]["sqlite_rows"] == "not a SQLite database"
    assert files["summary.json"]["excerpt"] == '{"covered": 7}'
    # Secrets and files that are not a summary stay out.
    assert "excerpt" not in files["report.md"] and "excerpt" not in files["notes.txt"]
    assert not list(tmp_path.glob("tests.sqlite-*"))


def test_work_of_a_failed_attempt_still_counts(tmp_path: Path) -> None:
    before = snapshot_outputs(tmp_path)
    (tmp_path / "part.csv").write_text("1\n")
    failed = build_receipt(tmp_path, before, snapshot_outputs(tmp_path))
    again = snapshot_outputs(tmp_path)
    assert build_receipt(tmp_path, again, again)["changed"] is False
    retried = build_receipt(tmp_path, again, again, earlier=failed)
    assert retried["changed"] is True and _files(retried)["part.csv"]["change"] == "added"
    (tmp_path / "part.csv").unlink()
    after = snapshot_outputs(tmp_path)
    assert build_receipt(tmp_path, again, after, earlier=failed)["changed"] is False


def test_receipt_is_bounded_and_keeps_the_changes(tmp_path: Path) -> None:
    for number in range(30):
        (tmp_path / f"{'long' * 50}{number}.csv").write_text("x\n")
    before = snapshot_outputs(tmp_path)
    (tmp_path / "manifest.json").write_text("я" * 5_000)
    receipt = build_receipt(tmp_path, before, snapshot_outputs(tmp_path, before))
    assert len(json.dumps(receipt)) <= RECEIPT_CHARS
    assert receipt["files"][0]["path"] == "manifest.json"
    assert receipt["total_files"] == 31


def test_only_a_system_receipt_is_read_back() -> None:
    assert step_receipt(None) is None
    assert step_receipt({"outputs_receipt": {"changed": True, "files": []}}) is None
    good = {"schema_version": "outputs-receipt.v1", "changed": True, "files": []}
    assert step_receipt({"outputs_receipt": good}) == good


def test_metrics_stay_listed_behind_a_flood_of_newer_samples(tmp_path: Path) -> None:
    before = snapshot_outputs(tmp_path)
    (tmp_path / "metrics.json").write_text('{"f1": 0.8}')
    os.utime(tmp_path / "metrics.json", (1, 1))
    for number in range(100):
        (tmp_path / f"sample-{number}.txt").write_text("text")
    receipt = build_receipt(tmp_path, before, snapshot_outputs(tmp_path, before))
    assert receipt["files"][0]["path"] == "metrics.json"
    assert receipt["files"][0]["excerpt"] == '{"f1": 0.8}'
