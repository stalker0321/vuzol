"""A bare "continue" returns to the parked goal; a new request starts a new one."""

import uuid
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from vuzol.leadership.events import live_or_draft
from vuzol.leadership.parking import is_resume_request
from vuzol.leadership.persistence import ManagedGoal


@pytest.fixture
def anyio_backend():
    return "asyncio"


@pytest.mark.parametrize(
    "text",
    [
        "продолжай работу",
        "продолжай рыботу",
        "Продолжай!",
        "возобнови",
        "вернись",
        "Вернёмся к отложенной цели",
        "давай дальше",
        "continue",
        "resume",
        "please continue the work",
    ],
)
def test_resume_requests(text):
    assert is_resume_request(text)


@pytest.mark.parametrize(
    "text",
    [
        "",
        "работу",
        "что дальше?",
        "не продолжай",
        "верни кнопку на главную",
        "продолжи список товаров на странице",
        "continue with a new landing page",
        "Продолжай. И сделай ещё отдельный бот для заказов.",
    ],
)
def test_other_messages_are_not_resume_requests(text):
    assert not is_resume_request(text)


def _parked():
    return ManagedGoal(
        id=uuid.uuid4(),
        project_id="p",
        owner_user_id=42,
        lifecycle="parked",
        integration_branch="vuzol/p/old",
        current_package_id=None,
        version=3,
        fence_epoch=2,
        constraints={"parked": {"lifecycle": "active", "waiting_reason": None, "package": None}},
    )


async def _admit(session, text, **extra):
    return await live_or_draft(
        session,
        project_id="p",
        owner_user_id=42,
        discussion=SimpleNamespace(id=uuid.uuid4(), chat_id=1, message_thread_id=1),
        text=text,
        scope=text,
        criteria=[],
        constraints={},
        branch_prefix="vuzol/",
        **extra,
    )


@pytest.fixture
def effects(monkeypatch):
    wakeup, status = AsyncMock(), AsyncMock()
    monkeypatch.setattr("vuzol.leadership.wakeups.enqueue_goal_wakeup", wakeup)
    monkeypatch.setattr("vuzol.leadership.service.enqueue_goal_status", status)
    return SimpleNamespace(wakeup=wakeup, status=status)


@pytest.mark.anyio
async def test_resume_message_returns_to_the_parked_goal(effects):
    parked = _parked()
    session = AsyncMock()
    session.add = Mock()
    # No live goal, the parked one, then the unpark's own live-goal check.
    session.scalar.side_effect = [None, parked, None]
    goal = await _admit(session, "продолжай рыботу", resume_parked=True)
    assert goal is parked
    assert (goal.lifecycle, goal.integration_branch) == ("active", "vuzol/p/old")
    assert "parked" not in goal.constraints
    assert [call.args[0].event_type for call in session.add.call_args_list] == [
        "managed_goal.unparked"
    ]
    effects.wakeup.assert_awaited_once()
    effects.status.assert_awaited_once_with(session, parked)


@pytest.mark.anyio
@pytest.mark.parametrize(
    "text,extra",
    [
        ("Сделай бот для заказов", {"resume_parked": True}),
        # Queued and restart admissions ask for a new goal, whatever the words.
        ("продолжай", {}),
    ],
)
async def test_new_request_leaves_the_parked_goal_alone(effects, text, extra):
    session = AsyncMock()
    session.add = Mock()
    session.scalar.return_value = None
    goal = await _admit(session, text, **extra)
    assert goal.lifecycle == "draft"
    assert goal.integration_branch == f"vuzol/p/{goal.id.hex}"
    # Only the live-goal lookup ran: the parked goal was never read or changed.
    assert session.scalar.await_count == 1
    effects.wakeup.assert_not_awaited()
