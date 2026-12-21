"""Capture is not acceptance, even if the files repeat every criterion word."""

import asyncio
import json
import subprocess
from types import SimpleNamespace

import pytest

from vuzol.execution.git import GitError
from vuzol.leadership.evidence import (
    GOAL_HEAD_CHECKER,
    OMITTED_KEY,
    changed_paths,
    observe_commit,
)
from vuzol.leadership.verification import review_body


def test_snapshot_uses_the_commit_not_dirty_or_untracked_files(tmp_path):
    subprocess.run(["git", "init", str(tmp_path)], check=True, capture_output=True)
    subprocess.run(
        ["git", "-C", str(tmp_path), "config", "user.email", "test@example.org"], check=True
    )
    subprocess.run(["git", "-C", str(tmp_path), "config", "user.name", "Fixture"], check=True)
    readme = tmp_path / "README.md"
    readme.write_text("Working OAuth login is a TODO\n")
    subprocess.run(["git", "-C", str(tmp_path), "add", "README.md"], check=True)
    subprocess.run(
        ["git", "-C", str(tmp_path), "commit", "-m", "fixture"], check=True, capture_output=True
    )
    commit = subprocess.check_output(
        ["git", "-C", str(tmp_path), "rev-parse", "HEAD"], text=True
    ).strip()
    readme.write_text("Pretend it works now\n")
    (tmp_path / "secrets.txt").write_text("untracked")
    assert asyncio.run(observe_commit(str(tmp_path), commit)) == {
        "README.md": "Working OAuth login is a TODO\n"
    }
    assert GOAL_HEAD_CHECKER != "goal_head_v1"
    with pytest.raises(GitError):
        asyncio.run(observe_commit(str(tmp_path), "HEAD"))


def _commit_files(tmp_path, files: dict[str, bytes]) -> str:
    subprocess.run(["git", "init", str(tmp_path)], check=True, capture_output=True)
    subprocess.run(
        ["git", "-C", str(tmp_path), "config", "user.email", "test@example.org"], check=True
    )
    subprocess.run(["git", "-C", str(tmp_path), "config", "user.name", "Fixture"], check=True)
    for name, data in files.items():
        target = tmp_path / name
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(data)
    subprocess.run(["git", "-C", str(tmp_path), "add", "-A"], check=True)
    subprocess.run(
        ["git", "-C", str(tmp_path), "commit", "-m", "fixture"], check=True, capture_output=True
    )
    return subprocess.check_output(
        ["git", "-C", str(tmp_path), "rev-parse", "HEAD"], text=True
    ).strip()


def test_a_repository_over_120_kb_is_still_captured_and_fits_the_prompt(tmp_path):
    # Live `pharos`: ~240 KB of source made the whole snapshot goal_snapshot_unavailable.
    body = "x = 1\n" * 2_000
    commit = _commit_files(
        tmp_path,
        {f"src/mod{i}.py": body.encode() for i in range(10)}
        | {f"tests/test_{i}.py": body.encode() for i in range(10)}
        | {"README.md": b"# Demo\n", "logo.png": b"\x89PNG\r\n\x1a\n\xff\xfe\x00"},
    )
    files = asyncio.run(observe_commit(str(tmp_path), commit))
    assert files["README.md"] == "# Demo\n"
    assert any(name.startswith("src/") for name in files)
    assert OMITTED_KEY in files and "tests/test_9.py" in files[OMITTED_KEY]
    assert "logo.png" in files[OMITTED_KEY]
    assert sum(len(text) for text in files.values()) < 30_000
    assert all(len(text) <= 12_000 for text in files.values())


def test_binary_files_are_marked_without_failing_snapshot(tmp_path):
    commit = _commit_files(
        tmp_path,
        {"README.md": b"# Demo\n", "logo.png": b"\x89PNG\r\n\x1a\n\xff\xfe\x00"},
    )
    files = asyncio.run(observe_commit(str(tmp_path), commit))
    assert files == {"README.md": "# Demo\n", "logo.png": "[binary]"}


def test_changed_files_are_kept_before_the_rest(tmp_path):
    body = "y = 2\n" * 3_000
    commit = _commit_files(tmp_path, {f"src/m{i}.py": body.encode() for i in range(8)})
    changes = "diff --git a/src/m7.py b/src/m7.py\n+y = 2\n"
    files = asyncio.run(observe_commit(str(tmp_path), commit, preferred=changed_paths(changes)))
    assert "src/m7.py" in files
    assert OMITTED_KEY in files


def test_review_body_trims_an_old_oversized_snapshot():
    goal = SimpleNamespace(
        scope_revision=1,
        original_request="Сделать",
        scope_text="Сделать",
        criteria=[{"id": "c1", "description": "Работает"}],
    )
    files = {f"src/m{i}.py": "z = 3\n" * 5_000 for i in range(20)}
    body = review_body(goal, "a" * 40, files, None, "+x\n" * 40_000)
    assert len(json.dumps(body, ensure_ascii=False)) < 40_000 - 3_000
    assert "src/m0.py" in body["files"]
