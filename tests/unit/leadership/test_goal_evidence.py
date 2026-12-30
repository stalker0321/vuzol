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


def test_goal_verifier_invokes_adapter_for_prompt_with_outputs_over_40k(monkeypatch):
    import uuid
    from contextlib import asynccontextmanager
    from unittest.mock import AsyncMock

    from tests.unit.providers.test_pi_adapter import profile as pi_profile

    from vuzol.config.models import ProviderRole
    from vuzol.config.settings import HardLimits
    from vuzol.leadership import verification as verification_mod
    from vuzol.leadership.evidence import PENDING_CHECKER, observation_digest
    from vuzol.leadership.fencing import TurnClaim
    from vuzol.leadership.verification import GoalVerifier
    from vuzol.providers.domain import NormalizedUsage, ProviderResult, ProviderResultStatus

    goal_id = uuid.uuid4()
    head = "a" * 40
    criteria = [{"id": "c1", "description": "Работает"}]
    files = {
        "src/m0.py": "x" * 12_000,
        "src/m1.py": "y" * 7_500,
    }
    changes = "diff --git a/src/m0.py b/src/m0.py\n" + ("+z = 1\n" * 1_500)
    validation = [{"evidence_path": "runtime/validation/1", "command": "pytest", "exit_code": 0}]
    outputs = [{"evidence_path": "runtime/outputs/1", "summary": "ok " * 1_500}]
    digest = observation_digest(files, validation, changes, outputs)

    goal = SimpleNamespace(
        id=goal_id,
        lifecycle="active",
        scope_revision=1,
        fence_epoch=1,
        original_request="Сделать " * 600,
        scope_text="Описание " * 600,
        criteria=criteria,
        constraints={},
    )
    row = SimpleNamespace(
        id=uuid.uuid4(),
        criterion_id="c1",
        description="Работает",
        artifact_digest=digest,
        observation={
            "files": files,
            "runtime_validation": validation,
            "changes": changes,
            "outputs": outputs,
        },
        verdict="pending",
        checker=PENDING_CHECKER,
        explanation="",
        evidence_paths=[],
    )

    class _FakeSession:
        async def get(self, model, key, **_kwargs):
            if key == goal_id:
                return goal
            if key == row.id:
                return row
            return None

        async def scalars(self, _stmt):
            return [row]

        def add(self, _obj):
            return None

    class _FakeFactory:
        @asynccontextmanager
        async def __call__(self):
            yield _FakeSession()

        begin = __call__

    monkeypatch.setattr(verification_mod, "_current_head", AsyncMock(return_value=head))
    monkeypatch.setattr(verification_mod, "claim_current", AsyncMock(return_value=True))

    captured_requests = []

    async def _fake_invoke(_factory, _profile, _adapter, request, **_kwargs):
        captured_requests.append(request)
        return ProviderResult(
            status=ProviderResultStatus.SUCCEEDED,
            adapter_version="test-v1",
            structured_output={
                "result_commit": head,
                "criteria": [
                    {
                        "criterion_id": "c1",
                        "verdict": "pass",
                        "explanation": "ok",
                        "evidence_paths": ["src/m0.py"],
                    }
                ],
            },
            usage=NormalizedUsage(duration_ms=10),
        )

    monkeypatch.setattr(verification_mod, "invoke", _fake_invoke)
    reviewer_profile = pi_profile().model_copy(
        update={
            "roles": frozenset({ProviderRole.REVIEWER}),
            "context_limit": 200_000,
            "output_limit": 4_000,
        }
    )
    verifier = GoalVerifier(
        _FakeFactory(),
        reviewer_profile,
        AsyncMock(),
        limits=HardLimits(),
    )
    claim = TurnClaim(goal_id, uuid.uuid4(), "worker", 1, 1)
    assert PENDING_CHECKER == "goal_snapshot_v2"
    asyncio.run(verifier.verify(goal_id, claim=claim))
    assert len(captured_requests) == 1
    prompt_len = len(captured_requests[0].original_input or "")
    assert 40_000 < prompt_len <= 46_000
    assert captured_requests[0].role is ProviderRole.REVIEWER
