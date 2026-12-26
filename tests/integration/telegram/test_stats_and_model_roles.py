"""The ``/stats`` queries and the personal-role overrides against real PostgreSQL."""

import uuid
from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from tests.integration.storage.helpers import storage
from tests.unit.projects.test_model_matrix import bundle
from tests.unit.projects.test_system_role_models import api
from vuzol.leadership.persistence import GoalDelegation, ManagedGoal
from vuzol.projects.system_role_models import (
    get_system_role_overrides,
    resolve_system_role_profile,
    set_system_role_override,
)
from vuzol.storage.models import ProjectDiscussionSession, Run, Task, UsageRecord
from vuzol.storage.types import TaskStatus
from vuzol.telegram.outcome_stats import format_outcomes_html, load_outcomes
from vuzol.telegram.usage_stats import load_usage, summarize

pytestmark = [pytest.mark.postgresql, pytest.mark.anyio]


def _task(status: TaskStatus, created_at: datetime, project_id: str | None = "site") -> Task:
    return Task(
        id=uuid.uuid4(),
        user_id=1,
        project_id=project_id,
        original_text="x",
        task_type="coding",
        status=status,
        created_at=created_at,
    )


def _run(task: Task, category: str | None, created_at: datetime) -> Run:
    return Run(
        task_id=task.id,
        workflow_type="coding",
        workflow_version="1",
        budget_mode="balanced",
        configuration_revision="a" * 64,
        policy_revision="b" * 64,
        failure_category=category,
        created_at=created_at,
    )


async def _add_goal(
    session: AsyncSession, *, project: str, lifecycle: str, reason: str | None, at: datetime
) -> None:
    discussion = ProjectDiscussionSession(
        id=uuid.uuid4(),
        project_id=project,
        chat_id=-100,
        message_thread_id=int(uuid.uuid4().int % 10**6) + 1,
    )
    session.add(discussion)
    await session.flush()
    delegation = GoalDelegation(
        id=uuid.uuid4(),
        project_id=project,
        owner_user_id=1,
        agent_principal_id="agent:lead",
        policy_revision="a" * 64,
        integration_branch="b",
    )
    session.add(delegation)
    await session.flush()
    session.add(
        ManagedGoal(
            project_id=project,
            owner_user_id=1,
            discussion_session_id=discussion.id,
            delegation_id=delegation.id,
            original_request="x",
            scope_text="x",
            lifecycle=lifecycle,
            waiting_reason=reason,
            integration_branch="b",
            created_at=at,
        )
    )
    await session.flush()


async def test_outcomes_are_counted_by_window_and_last_run(postgres_dsn: str) -> None:
    engine, factory = storage(postgres_dsn)
    now = datetime.now(UTC)
    recent, older, ancient = (now - timedelta(days=days) for days in (1, 20, 40))
    try:
        async with factory.begin() as session:
            failed = _task(TaskStatus.FAILED, recent)
            tasks = [
                failed,
                _task(TaskStatus.COMPLETED, recent),
                _task(TaskStatus.COMPLETED, older),
                _task(TaskStatus.COMPLETED, ancient),
                _task(TaskStatus.CANCELLED, older, None),
            ]
            session.add_all(tasks)
            await session.flush()
            session.add_all(
                [
                    _run(failed, "rate_limited", recent),
                    _run(failed, "timeout", recent + timedelta(hours=1)),
                ]
            )
            await _add_goal(
                session, project="site", lifecycle="waiting", reason="plan_approval", at=recent
            )
            await _add_goal(session, project="bot", lifecycle="completed", reason=None, at=older)
        async with factory() as session:
            data = await load_outcomes(session, project_names={"site": "Site"}, now=now)
        counts = {(item.project_id, item.state): (item.week, item.month) for item in data.tasks}
        assert counts == {
            ("site", "failed"): (1, 1),
            ("site", "completed"): (1, 2),
            (None, "cancelled"): (0, 1),
        }
        assert {(g.project_id, g.state, g.week, g.month) for g in data.goals} == {
            ("site", "waiting", 1, 1),
            ("bot", "completed", 0, 1),
        }
        assert list(data.goal_reasons) == [("waiting", "plan_approval", 1)]
        assert list(data.task_failures) == [("timeout", 1)]
        assert "Site" in format_outcomes_html(data, limit=4000)
    finally:
        await engine.dispose()


async def test_usage_is_grouped_without_mixing_unlike_calls(postgres_dsn: str) -> None:
    engine, factory = storage(postgres_dsn)
    now = datetime.now(UTC)

    def record(**changes: object) -> UsageRecord:
        fields: dict[str, object] = {
            "provider": "claude",
            "profile_id": "claude-a",
            "model": "m",
            "purpose": "coding",
            "outcome": "succeeded",
            "duration_ms": 10,
            "input_tokens": 100,
            "cached_tokens": 300,
            "output_tokens": 5,
            "cost_units": Decimal("0.5"),
            "cost_known": True,
            "created_at": now - timedelta(days=1),
        }
        return UsageRecord(**(fields | changes))

    try:
        async with factory.begin() as session:
            session.add_all(
                [
                    record(),
                    record(),
                    record(
                        outcome="timeout",
                        duration_ms=0,
                        cost_known=False,
                        input_tokens=9_000,
                        cached_tokens=None,
                    ),
                    record(purpose=None, provider="codex", cached_tokens=None, cost_units=None),
                    # A first call only writes the cache: a miss, not an unknown.
                    record(
                        purpose="review",
                        input_tokens=0,
                        cached_tokens=None,
                        cache_creation_input_tokens=100,
                    ),
                    record(created_at=now - timedelta(days=8)),
                    record(purpose="probe"),
                    record(outcome="not_sent"),
                ]
            )
        async with factory() as session:
            groups = await load_usage(session, now=now)
        assert sorted(group.calls for group in groups) == [1, 1, 1, 2]
        total = summarize(groups)
        assert (total.calls, total.errors) == (5, 1)
        assert (total.input_tokens, total.cached_tokens) == (1000, 600)
        assert total.cache_hit_percent == pytest.approx(100 * 600 / 900)
        assert (total.cost, total.estimated_cost) == (Decimal("1.5"), Decimal("0.5"))
    finally:
        await engine.dispose()


async def test_role_override_round_trip(postgres_dsn: str) -> None:
    engine, factory = storage(postgres_dsn)
    first, second = api("first"), api("second")
    registries = bundle(first, second)

    async def choose(profile_id: str | None) -> str:
        async with factory.begin() as session:
            await set_system_role_override(
                session,
                role_key="inbox",
                profile_id=profile_id,
                user_id=42,
                registries=registries,
            )
        async with factory() as session:
            return await resolve_system_role_profile(
                session, "inbox", default_profile_id="default", registries=registries
            )

    try:
        assert await choose("first") == "first"
        async with factory() as session:
            before = (await get_system_role_overrides(session))["inbox"]
        assert await choose("second") == "second"
        async with factory() as session:
            after = (await get_system_role_overrides(session))["inbox"]
        assert after.updated_by == 42 and after.updated_at > before.updated_at
        assert await choose(None) == "default"
    finally:
        await engine.dispose()
