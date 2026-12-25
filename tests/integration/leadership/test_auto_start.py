"""Ordinary work starts without a plan approval; everything else still waits for the owner."""
# ruff: noqa: RUF001

import pytest
from sqlalchemy import select
from tests.fakes.telegram import FakeTelegramClient
from tests.integration.leadership.planning_helpers import run_planner
from tests.integration.leadership.test_managed_goal_flow import (
    CHAT,
    OWNER,
    THREAD,
    _enable,
    _factory,
    _session,
)
from tests.integration.leadership.test_owner_ux import runtime as runtime
from tests.integration.leadership.test_plan_revisions import start
from tests.integration.leadership.test_readable_cards import drain
from tests.integration.leadership.test_task_control import command
from tests.unit.test_telegram_reply_chunks import visible

from vuzol.leadership.evidence import assess_completion
from vuzol.leadership.persistence import ManagedGoal, has_owner_mandate
from vuzol.storage.models import (
    Event,
    PlanRevision,
    Task,
    TelegramMessageLink,
    WorkPackage,
)
from vuzol.storage.types import PlanRevisionState, WorkPackageStatus
from vuzol.telegram.controls import TelegramControlService
from vuzol.telegram.domain import ControlUpdate, IngressStatus

pytestmark = [pytest.mark.postgresql, pytest.mark.anyio]


@pytest.fixture
def anyio_backend():
    return "asyncio"


def plan(count=1, **fields):
    return {
        "title": "Отметка о готовности появится в проекте",
        "items": [
            {
                "local_id": f"step-{n}",
                "summary": f"Записать отметку {n}",
                "goal": f"Write marker {n} into src/marker_{n}.txt",
                "allowed_scope": f"src/marker_{n}.txt",
                "expected_outcome": "Отметка записана",
                "completion_criteria": ["Отметка читается из файла."],
                "dependencies": [f"step-{n - 1}"] if n > 1 else [],
                **(fields if n == count else {}),
            }
            for n in range(1, count + 1)
        ],
    }


async def proposed(
    factory, payload, *, auto_start=True, origin="telegram", request=None, client=None
):
    goal_id = await _enable(factory, await _session(factory))
    async with factory.begin() as session:
        goal = await session.get(ManagedGoal, goal_id)
        # As the owner's own message arrives: a draft without a go-ahead.
        goal.lifecycle = "draft"
        goal.constraints = {
            **{k: v for k, v in goal.constraints.items() if k != "owner_mandate"},
            "mandate_required": True,
            "request_origin": {"channel": origin, "display_name": "test"},
        }
        if request:
            goal.original_request = goal.scope_text = request
    asked = await command(factory, goal_id, "request_plan", {"goal": "marker", "constraints": []})
    assert asked.status == "applied", asked.reason
    # The card of the preparation is on screen before the plan arrives.
    await drain(factory, client or FakeTelegramClient())
    assert await run_planner(factory, payload, auto_start=auto_start)
    return goal_id


async def state(factory, goal_id):
    async with factory() as session:
        goal = await session.get(ManagedGoal, goal_id)
        package = await session.get(WorkPackage, goal.current_package_id)
        revision = await session.get(PlanRevision, package.head_revision_id)
        return goal, package, revision


@pytest.mark.parametrize("count", [1, 3])
async def test_clear_low_risk_goal_starts_with_one_short_notice(postgres_dsn, count):
    async with _factory(postgres_dsn) as factory:
        client = FakeTelegramClient()
        goal_id = await proposed(factory, plan(count, suggested_risk="medium"), client=client)
        goal, package, revision = await state(factory, goal_id)
        assert goal.lifecycle == "active" and goal.waiting_reason is None
        assert has_owner_mandate(goal)
        # The policy starts work; it never signs as the owner.
        assert revision.approved_by_user_id is None
        client.sent.clear()
        client.sent_keyboards.clear()
        await drain(factory, client)
        cards = [visible(body) for _, _, body in client.sent]
        started = [text for text in cards if "В РАБОТЕ" in text]
        assert len(started) == 1
        shown = [line for line in started[0].splitlines() if line.strip()]
        assert len(shown) <= 4 and len(started[0]) <= 500
        assert "Отметка о готовности" in started[0]
        assert "🔍 В конце отдельная проверка: Отметка читается из файла." in started[0]
        assert not any("Нужно одобрить план" in text or "marker_1.txt" in text for text in cards)
        assert any(
            [label for label, _ in row] == ["⏸ Пауза", "⏹ Остановить"]
            for keyboard in client.sent_keyboards
            for row in keyboard
        )
        async with factory() as session:
            event = await session.scalar(
                select(Event).where(Event.event_type == "managed_goal.plan_auto_started")
            )
            assert event.actor_type == "system"
            assert event.payload["content_hash"] == revision.content_hash
        started_task = await start(factory, goal_id)
        assert started_task.status == "applied", started_task.reason
        goal, package, revision = await state(factory, goal_id)
        assert package.status is WorkPackageStatus.RUNNING
        assert revision.state is PlanRevisionState.APPROVED
        assert revision.approved_by_user_id is None
        async with factory() as session:
            # Starting without a button proves nothing: the goal still needs its review.
            goal = await session.get(ManagedGoal, goal_id)
            assessment = await assess_completion(session, goal)
            assert not assessment.satisfied and assessment.missing
        client.sent.clear()
        await drain(factory, client)
        assert not any("marker_1.txt" in body for _, _, body in client.sent)


@pytest.mark.parametrize(
    ("fields", "why"),
    [
        ({"suggested_risk": "high", "work_kind": "data"}, "повышенным риском"),
        ({"needs_approval": True}, "повышенным риском"),
        ({"summary": "Выкатить отметку в прод"}, "за пределами проекта"),
        ({"summary": "Нужно решение владельца: какой текст?"}, "без твоего выбора"),
    ],
)
async def test_risky_or_unclear_plan_waits_and_says_why(postgres_dsn, fields, why):
    async with _factory(postgres_dsn) as factory:
        client = FakeTelegramClient()
        goal_id = await proposed(factory, plan(1, **fields), client=client)
        goal, package, revision = await state(factory, goal_id)
        assert goal.lifecycle == "waiting" and goal.waiting_reason == "plan_approval"
        assert not has_owner_mandate(goal)
        client.sent.clear()
        client.sent_keyboards.clear()
        await drain(factory, client)
        (card,) = [
            visible(body) for _, _, body in client.sent if "Нужно одобрить план" in visible(body)
        ]
        assert "Почему спрашиваю:" in card and why in card
        assert ("Тип: 📊 данные" in card) is ("work_kind" in fields)
        assert (await start(factory, goal_id)).status != "applied"
        goal, package, revision = await state(factory, goal_id)
        assert package.status is WorkPackageStatus.DRAFT
        assert revision.state is PlanRevisionState.DRAFT
        async with factory() as session:
            assert await session.scalar(select(Task.id)) is None


@pytest.mark.parametrize(
    "options",
    [
        {"auto_start": False},
        {"origin": "mcp"},
        {"request": "Запиши отметку, но сначала покажи план"},
    ],
)
async def test_setting_outside_request_and_wish_to_see_the_plan_keep_the_button(
    postgres_dsn, options
):
    async with _factory(postgres_dsn) as factory:
        goal_id = await proposed(factory, plan(), **options)
        goal, _, _ = await state(factory, goal_id)
        assert goal.waiting_reason == "plan_approval" and not has_owner_mandate(goal)
        assert (await start(factory, goal_id)).status != "applied"
        assert (await state(factory, goal_id))[1].status is WorkPackageStatus.DRAFT


async def test_a_cleared_start_does_not_cover_a_later_risky_plan(postgres_dsn):
    async with _factory(postgres_dsn) as factory:
        goal_id = await proposed(factory, plan())
        _, _, first = await state(factory, goal_id)
        revised = await command(factory, goal_id, "revise_plan", {"reason": "нужно больше"})
        assert revised.status == "applied", revised.reason
        assert await run_planner(factory, plan(2, suggested_risk="high"), auto_start=True)
        goal, _, second = await state(factory, goal_id)
        assert second.id != first.id
        assert goal.waiting_reason == "plan_approval"
        assert (await start(factory, goal_id)).status != "applied"
        assert (await state(factory, goal_id))[1].status is WorkPackageStatus.DRAFT


@pytest.mark.parametrize(
    ("action", "lifecycle"), [("lead_pause", "paused"), ("lead_stop", "cancelled")]
)
async def test_the_start_notice_stops_the_work(postgres_dsn, runtime, action, lifecycle):
    async with _factory(postgres_dsn) as factory:
        goal_id = await proposed(factory, plan())
        client = FakeTelegramClient()
        client.next_message_id = 100
        await drain(factory, client)
        async with factory() as session:
            link = await session.scalar(
                select(TelegramMessageLink).where(
                    TelegramMessageLink.message_role == f"ls:{goal_id.hex}"
                )
            )
        started = await start(factory, goal_id)
        assert started.status == "applied", started.reason
        press = ControlUpdate(
            bot_id="test",
            update_id=960,
            callback_query_id="halt",
            chat_id=CHAT,
            message_thread_id=THREAD,
            message_id=link.message_id,
            user_id=99,
            action_kind=action,
            # The card on screen is older than the goal: the press still counts.
            goal_version=1,
        )
        controls = TelegramControlService(runtime, factory)
        stranger = await controls.accept(press)
        assert stranger.status is IngressStatus.REJECTED
        assert (await state(factory, goal_id))[0].lifecycle == "active"
        owner = press.model_copy(update={"user_id": OWNER, "callback_query_id": "halt-owner"})
        assert (await controls.accept(owner)).status is IngressStatus.HANDLED
        assert (await state(factory, goal_id))[0].lifecycle == lifecycle
        again = await controls.accept(owner.model_copy(update={"callback_query_id": "again"}))
        assert again.status is IngressStatus.REJECTED and again.reason == "goal_not_running"
