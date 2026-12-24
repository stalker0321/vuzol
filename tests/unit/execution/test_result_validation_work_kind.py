"""Validation of work whose proof is not a commit."""

from dataclasses import replace
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock

import pytest

from tests.unit.execution._test_result_validation_helpers import (
    CancellationContext,
    CommandDefinition,
    OutcomeKind,
    _handler,
    _inspection,
    _project,
    _request,
    _worktree,
)
from vuzol.leadership.work_kind import WorkProof
from vuzol.storage.types import WorkKind

SEEN = {"source": "server_op", "id": "1", "title": "Очистка диска", "state": "succeeded"}


def _bench(monkeypatch, tmp_path: Path, kind, *, files=(), proof=None):
    path = tmp_path / "wt"
    path.mkdir()
    git = MagicMock(
        require_clean_source=AsyncMock(),
        require_clean_worktree=AsyncMock(),
        require_no_remotes=AsyncMock(),
        inspect=AsyncMock(return_value=_inspection(files=files, diff=b"")),
        create_commit=AsyncMock(),
    )
    worktree = _worktree(path)
    # The project has a gate, but no runner is configured here: running it would block.
    project = _project(
        tmp_path, validation_commands=(CommandDefinition(name="tests", argv=("make", "test")),)
    )
    handler = _handler(git=git, worktree_root=tmp_path)
    monkeypatch.setattr(handler, "_grant_access", AsyncMock(return_value=None))
    monkeypatch.setattr(handler, "_load", AsyncMock(return_value=(worktree, project, path)))
    monkeypatch.setattr(handler, "_persist", AsyncMock())
    collect = AsyncMock(return_value=proof or WorkProof(WorkKind(kind), (SEEN,)))
    monkeypatch.setattr("vuzol.execution.result_validation.collect_proof", collect)
    request = replace(_request(worktree), payload={"work_kind": kind})
    return handler, request, git


@pytest.fixture
def anyio_backend() -> str:
    return "asyncio"


@pytest.mark.anyio
async def test_operation_passes_on_its_record_without_project_gates(monkeypatch, tmp_path):
    handler, request, _ = _bench(monkeypatch, tmp_path, "ops")
    outcome = await handler.execute(request, CancellationContext())
    assert outcome.kind is OutcomeKind.SUCCEEDED, outcome.summary
    for evidence in (outcome.result, outcome.result["structured_output"]):
        assert evidence["work_proof"]["observations"] == [SEEN]
        assert evidence["changed_files"] == []


@pytest.mark.anyio
async def test_operation_must_not_change_files(monkeypatch, tmp_path):
    handler, request, git = _bench(monkeypatch, tmp_path, "ops", files=("a.py",))
    outcome = await handler.execute(request, CancellationContext())
    assert outcome.category == "validation_ops_changed_repository"
    git.create_commit.assert_not_awaited()


@pytest.mark.anyio
@pytest.mark.parametrize("kind", ["data", "experiment", "ops"])
@pytest.mark.parametrize("files", [(), ("README.md",)])
async def test_missing_proof_blocks_before_any_commit(monkeypatch, tmp_path, kind, files):
    missing = WorkProof(WorkKind(kind), problem="nothing recorded")
    handler, request, git = _bench(monkeypatch, tmp_path, kind, files=files, proof=missing)
    outcome = await handler.execute(request, CancellationContext())
    assert (outcome.kind, outcome.category, outcome.summary) == (
        OutcomeKind.BLOCKED,
        "validation_proof_missing",
        "nothing recorded",
    )
    git.create_commit.assert_not_awaited()


@pytest.mark.anyio
async def test_unknown_kind_is_not_treated_as_code(monkeypatch, tmp_path):
    handler, request, _ = _bench(monkeypatch, tmp_path, "data")
    odd = replace(request, payload={"work_kind": "deploy"})
    outcome = await handler.execute(odd, CancellationContext())
    assert outcome.kind is OutcomeKind.BLOCKED


@pytest.mark.anyio
async def test_code_repair_without_a_diff_is_still_refused(monkeypatch, tmp_path):
    handler, request, _ = _bench(monkeypatch, tmp_path, "data")
    monkeypatch.setattr(
        "vuzol.execution.result_validation.resolve_trusted_gates", lambda project: ()
    )
    code = replace(request, payload={"amend_repaired_result": True})
    outcome = await handler.execute(code, CancellationContext())
    assert outcome.category == "validation_empty_change"
