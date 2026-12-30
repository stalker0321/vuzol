"""propose_completion verifies pending evidence before it asks the owner."""

import uuid
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest

from vuzol.leadership.actor import Actor
from vuzol.leadership.commands import CommandStatus
from vuzol.leadership.evidence import CompletionAssessment
from vuzol.leadership.persistence import ManagedGoal
from vuzol.leadership.service import LeadershipCommandService

HEAD = "a" * 40


@pytest.fixture
def anyio_backend() -> str:
    return "asyncio"


def _setup(
    monkeypatch: pytest.MonkeyPatch,
    *,
    pending: bool,
    capture_error: str | None = None,
    finished: bool = False,
    active_run: bool = False,
) -> SimpleNamespace:
    goal = ManagedGoal(
        id=uuid.uuid4(),
        project_id="demo",
        lifecycle="active",
        version=3,
        fence_epoch=1,
        scope_revision=2,
        constraints={},
        criteria=[{"id": "tests", "description": "Tests pass."}],
    )
    session = AsyncMock()
    observations = [{"capture_error": capture_error}] if pending else []
    monkeypatch.setattr(
        "vuzol.leadership.service._pending_observations", AsyncMock(return_value=observations)
    )
    monkeypatch.setattr(
        "vuzol.leadership.service._wakeup_finished", AsyncMock(return_value=finished)
    )
    enqueue, question = AsyncMock(), AsyncMock()
    monkeypatch.setattr("vuzol.leadership.service._current_head", AsyncMock(return_value=HEAD))
    monkeypatch.setattr(
        "vuzol.leadership.service.goal_has_active_run", AsyncMock(return_value=active_run)
    )
    monkeypatch.setattr(
        "vuzol.leadership.service.assess_completion",
        AsyncMock(return_value=CompletionAssessment(False, (), ("tests",))),
    )
    monkeypatch.setattr("vuzol.leadership.service.enqueue_goal_wakeup", enqueue)
    monkeypatch.setattr("vuzol.leadership.service._enqueue_owner_question", question)
    ctx = SimpleNamespace(
        session=session, goal=goal, actor=Actor.agent("agent:demo", "worker"), uow=MagicMock()
    )
    return SimpleNamespace(
        service=LeadershipCommandService(AsyncMock(), enabled=True),
        ctx=ctx,
        goal=goal,
        enqueue=enqueue,
        question=question,
    )


@pytest.mark.anyio
async def test_pending_evidence_enqueues_verification(monkeypatch: pytest.MonkeyPatch) -> None:
    h = _setup(monkeypatch, pending=True)
    outcome = await h.service._propose_completion(h.ctx)
    assert outcome.status is CommandStatus.APPLIED
    assert h.goal.lifecycle == "active"
    assert h.goal.wakeup_condition is None
    h.question.assert_not_awaited()
    h.enqueue.assert_awaited_once()
    kwargs = h.enqueue.await_args.kwargs
    assert kwargs["idempotency_key"] == f"lead:verify:{h.goal.id}:2:{HEAD}"
    assert kwargs["goal_id"] == h.goal.id


@pytest.mark.anyio
async def test_active_detached_run_holds_completion_without_asking(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    h = _setup(monkeypatch, pending=True, active_run=True)
    outcome = await h.service._propose_completion(h.ctx)
    assert (outcome.status, outcome.reason) == (CommandStatus.WAITING, "detached_run_active")
    # The run's end wakes the lead; the goal itself is neither parked nor finished.
    assert h.goal.lifecycle == "active"
    h.question.assert_not_awaited()
    h.enqueue.assert_not_awaited()


@pytest.mark.anyio
async def test_verified_but_missing_evidence_asks_the_owner(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    h = _setup(monkeypatch, pending=False)
    outcome = await h.service._propose_completion(h.ctx)
    assert outcome.status is CommandStatus.WAITING
    assert outcome.reason == "evidence_not_recorded"
    assert h.goal.lifecycle == "waiting"
    assert h.goal.wakeup_condition is not None
    assert h.goal.wakeup_condition["missing"] == ["tests"]
    h.enqueue.assert_not_awaited()
    h.question.assert_awaited_once()


@pytest.mark.anyio
async def test_unreadable_snapshot_is_not_reverified(monkeypatch: pytest.MonkeyPatch) -> None:
    h = _setup(monkeypatch, pending=True, capture_error="goal_snapshot_unavailable")
    outcome = await h.service._propose_completion(h.ctx)
    assert outcome.status is CommandStatus.WAITING
    assert outcome.reason == "evidence_not_recorded"
    h.enqueue.assert_not_awaited()
    h.question.assert_awaited_once()
    assert "Не удалось прочитать итоговые файлы" in h.goal.wakeup_condition["question"]  # noqa: RUF001


@pytest.mark.anyio
async def test_finished_verification_without_verdict_asks_instead_of_looping(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    h = _setup(monkeypatch, pending=True, finished=True)
    outcome = await h.service._propose_completion(h.ctx)
    assert outcome.status is CommandStatus.WAITING
    assert outcome.reason == "evidence_not_recorded"
    h.enqueue.assert_not_awaited()
    assert "вердикта не дала" in h.goal.wakeup_condition["question"]


@pytest.mark.anyio
async def test_missing_evidence_includes_lead_reply_and_review_notes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    h = _setup(monkeypatch, pending=False)
    wakeup_id = uuid.uuid4()
    h.ctx.claim = SimpleNamespace(wakeup_id=wakeup_id)
    h.ctx.session.scalar = AsyncMock(
        return_value={"reply": "Этап готов, но без JDK сборку не проверить."}
    )

    async def _scalars(stmt: object) -> list[object]:
        if "managed_goal_evidence" in str(stmt):
            return [
                SimpleNamespace(
                    observation={"verdict": {"explanation": "Нет запуска Gradle в песочнице."}}
                )
            ]
        return []

    h.ctx.session.scalars = AsyncMock(side_effect=_scalars)
    outcome = await h.service._propose_completion(h.ctx)
    assert outcome.status is CommandStatus.WAITING
    assert outcome.reason == "evidence_not_recorded"
    question = h.goal.wakeup_condition["question"]
    assert "Этап готов, но без JDK сборку не проверить." in question
    assert "Проверка не подтвердила: Нет запуска Gradle в песочнице." in question
    assert "Принять результат в таком виде или доработать?" in question
