"""Compact rendering for lead draft plan cards."""

from __future__ import annotations

import uuid
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from vuzol.leadership.persistence import ManagedGoal
from vuzol.storage.models import (
    PlanRevision,
    ProjectDiscussionSession,
    WorkPackage,
)
from vuzol.storage.types import RiskLevel, WorkPackageStatus
from vuzol.telegram.work_package_projections import build_work_package_plan_card


@pytest.fixture
def anyio_backend() -> str:
    return "asyncio"


@pytest.mark.anyio
async def test_eight_item_led_draft_plan_renders_compactly_on_one_page() -> None:
    package_id = uuid.uuid4()
    revision_id = uuid.uuid4()
    goal_id = uuid.uuid4()
    session_id = uuid.uuid4()

    package = SimpleNamespace(
        id=package_id,
        head_revision_id=revision_id,
        session_id=session_id,
        managed_goal_id=goal_id,
        status=WorkPackageStatus.DRAFT,
        title="Первый этап клавиатуры Idiolect",
        cursor_ordinal=None,
        preview_url=None,
        last_failure_task_id=None,
        version=1,
    )
    revision = SimpleNamespace(
        id=revision_id,
        work_package_id=package_id,
        revision_number=1,
        content_hash="a" * 64,
        immutable_body={
            "items": [{"ordinal": i} for i in range(1, 9)],
        },
    )
    discussion = SimpleNamespace(
        id=session_id,
        active_work_package_id=package_id,
        chat_id=-100,
        message_thread_id=2286,
    )
    goal = SimpleNamespace(
        id=goal_id,
        constraints={
            "auto_start_blocked": {
                "revision_id": str(revision_id),
                "reasons": ["risk", "review_requested"],
            }
        },
    )
    risks = {
        1: RiskLevel.LOW,
        2: RiskLevel.MEDIUM,
        4: RiskLevel.HIGH,
    }
    items = [
        SimpleNamespace(
            ordinal=i,
            item_id=f"item-{i}",
            summary=f"Шаг {i}: сделать часть системы",
            goal=f"Цель шага {i}",
            expected_outcome=f"Ожидаемый результат {i}",
            allowed_scope="src/app/",
            trusted_checks=["pytest"],
            completion_criteria=[],
            work_kind="data" if i == 3 else None,
            suggested_risk=risks.get(i, RiskLevel.LOW),
        )
        for i in range(1, 9)
    ]

    class _FakeSession:
        async def get(self, model: object, key: object) -> object | None:
            if model is WorkPackage and key == package_id:
                return package
            if model is PlanRevision and key == revision_id:
                return revision
            if model is ProjectDiscussionSession and key == session_id:
                return discussion
            if model is ManagedGoal and key == goal_id:
                return goal
            return None

        scalars = AsyncMock(return_value=SimpleNamespace(all=lambda: items))

    card = await build_work_package_plan_card(_FakeSession(), package_id)  # type: ignore[arg-type]
    assert "Страница" not in card.html
    assert "🎯" not in card.html
    assert "📂" not in card.html
    assert "🔍" not in card.html
    assert "🧩" not in card.html
    assert "<b>1.</b>" in card.html
    assert "<b>8.</b>" in card.html
    assert "<b>3.</b> 📊 данные" in card.html
    assert "Почему спрашиваю:" in card.html
    # Only the high-risk item gets the warning; medium does not emit generic boilerplate.
    assert card.html.count("⚠️ <b>Важно:</b>") == 1
    assert "Планировщик отметил высокий риск." in card.html
