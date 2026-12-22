"""The owner learns why the lead stalled, not only that it did."""

import uuid
from typing import Any
from unittest.mock import AsyncMock

import pytest

from vuzol.leadership.persistence import ManagedGoal
from vuzol.leadership.service import request_owner_recovery

HEAD = "b" * 40


@pytest.fixture
def anyio_backend() -> str:
    return "asyncio"


def _goal() -> ManagedGoal:
    return ManagedGoal(
        id=uuid.uuid4(),
        project_id="demo",
        lifecycle="waiting",
        version=4,
        fence_epoch=1,
        scope_revision=1,
        constraints={},
        criteria=[{"id": "tests", "description": "Tests pass."}],
    )


def _patch(
    monkeypatch: pytest.MonkeyPatch, *, head: str | None, observations: list[dict[str, Any]]
) -> None:
    monkeypatch.setattr("vuzol.leadership.service._current_head", AsyncMock(return_value=head))
    monkeypatch.setattr(
        "vuzol.leadership.service._pending_observations", AsyncMock(return_value=observations)
    )
    monkeypatch.setattr(
        "vuzol.leadership.service._stopped_item_question", AsyncMock(return_value=None)
    )
    monkeypatch.setattr("vuzol.leadership.service._enqueue_owner_question", AsyncMock())


@pytest.mark.anyio
async def test_message_quotes_the_last_lead_reply(monkeypatch: pytest.MonkeyPatch) -> None:
    _patch(monkeypatch, head=None, observations=[])
    session = AsyncMock()
    session.scalar.return_value = {"reply": "Проверяю, что тесты зелёные, и закрываю цель."}
    goal = _goal()
    await request_owner_recovery(session, goal, "continuation_without_progress")
    assert goal.wakeup_condition is not None
    question = goal.wakeup_condition["question"]
    assert "Проверяю, что тесты зелёные, и закрываю цель." in question
    assert question.index("Последнее, что он написал") < question.index("«закрой цель»")
    assert "«запусти следующий шаг»" in question


@pytest.mark.anyio
async def test_message_names_an_unreadable_snapshot(monkeypatch: pytest.MonkeyPatch) -> None:
    _patch(monkeypatch, head=HEAD, observations=[{"capture_error": "goal_snapshot_unavailable"}])
    session = AsyncMock()
    goal = _goal()
    await request_owner_recovery(session, goal, "continuation_without_progress")
    assert goal.wakeup_condition is not None
    question = goal.wakeup_condition["question"]
    assert "Не удалось прочитать итоговые файлы" in question  # noqa: RUF001
    assert "«покажи, что осталось»" in question
    session.scalar.assert_not_awaited()


@pytest.mark.anyio
async def test_message_without_any_context_keeps_the_suggestions(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _patch(monkeypatch, head=None, observations=[])
    session = AsyncMock()
    session.scalar.return_value = None
    goal = _goal()
    await request_owner_recovery(session, goal, "continuation_without_progress")
    assert goal.wakeup_condition is not None
    question = goal.wakeup_condition["question"]
    assert "остановился" in question
    assert "«закрой цель»" in question
