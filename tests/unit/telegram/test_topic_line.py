"""A lead that is thinking, queued or retrying soon is never shown as waiting on the owner.

The queries run on an in-memory SQLite copy of the tables they read: column names
and types only, without PostgreSQL constraints and server defaults.
"""

import uuid
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any, cast

import pytest
from sqlalchemy import JSON, Column, Executable, MetaData, Table, create_engine
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import Session

from vuzol.config.models import ProviderProfileConfig
from vuzol.leadership.persistence import LeadershipInference, LeadershipTurn, ManagedGoal
from vuzol.storage.base import Base
from vuzol.storage.models import (
    ProjectTaskQueueItem,
    Step,
    SupervisedProcess,
    Task,
    TransactionalOutbox,
)
from vuzol.storage.types import DeliveryStatus
from vuzol.telegram.topic_line import profile_labels, topic_line

PROJECT = "vuzol"


@pytest.fixture
def anyio_backend() -> str:
    return "asyncio"


class AsyncFacade:
    """The three awaitable reads the topic line makes, over a synchronous session."""

    def __init__(self, session: Session) -> None:
        self._session = session

    async def execute(self, statement: Executable) -> Any:
        return self._session.execute(statement)

    async def scalar(self, statement: Executable) -> Any:
        return self._session.scalar(statement)

    async def scalars(self, statement: Executable) -> Any:
        return self._session.scalars(statement)


@pytest.fixture
def session() -> Iterator[Session]:
    metadata = MetaData()
    for model in (
        ManagedGoal,
        LeadershipTurn,
        LeadershipInference,
        TransactionalOutbox,
        SupervisedProcess,
        Task,
        Step,
        ProjectTaskQueueItem,
    ):
        source = Base.metadata.tables[model.__tablename__]
        Table(
            source.name,
            metadata,
            *(
                Column(
                    column.name,
                    JSON() if isinstance(column.type, JSON) else column.type,
                    primary_key=column.primary_key,
                )
                for column in source.columns
            ),
        )
    engine = create_engine("sqlite://")
    try:
        metadata.create_all(engine)
        with Session(engine) as opened:
            yield opened
    finally:
        engine.dispose()


def draft_goal(session: Session) -> ManagedGoal:
    goal = ManagedGoal(
        id=uuid.uuid4(),
        project_id=PROJECT,
        owner_user_id=1,
        discussion_session_id=uuid.uuid4(),
        delegation_id=uuid.uuid4(),
        original_request="ship the marker",
        scope_text="marker files only",
        lifecycle="draft",
        integration_branch="vuzol-managed/vuzol/marker",
    )
    session.add(goal)
    session.flush()
    return goal


def wakeup(session: Session, goal: ManagedGoal, status: DeliveryStatus, delay: timedelta) -> None:
    session.add(
        TransactionalOutbox(
            destination="project_lead",
            operation_type="lead_wakeup",
            linked_entity_type="managed_goal",
            linked_entity_id=goal.id,
            idempotency_key=f"lead:wakeup:{goal.id}",
            payload={"goal_id": str(goal.id)},
            status=status,
            available_at=datetime.now(UTC) + delay,
        )
    )
    session.flush()


def claimed_turn(session: Session, goal: ManagedGoal, profile_id: str) -> LeadershipTurn:
    turn = LeadershipTurn(
        id=uuid.uuid4(),
        goal_id=goal.id,
        wakeup_id=uuid.uuid4(),
        lease_epoch=1,
        goal_version=1,
        scope_revision=1,
        fence_epoch=1,
        profile_id=profile_id,
        status="claimed",
        owner="lead-worker",
    )
    session.add(turn)
    session.flush()
    return turn


async def shown(session: Session, labels: dict[str, str] | None = None) -> str:
    return await topic_line(cast(AsyncSession, AsyncFacade(session)), PROJECT, labels or {})


@pytest.mark.anyio
@pytest.mark.parametrize("status", [DeliveryStatus.PENDING, DeliveryStatus.LEASED])
async def test_a_wakeup_due_soon_means_the_lead_is_thinking(
    session: Session, status: DeliveryStatus
) -> None:
    wakeup(session, draft_goal(session), status, timedelta(minutes=5))
    assert await shown(session) == "🧭 Лид думает"


@pytest.mark.anyio
async def test_a_distant_wakeup_still_waits_for_the_owner(session: Session) -> None:
    wakeup(session, draft_goal(session), DeliveryStatus.PENDING, timedelta(hours=1))
    assert await shown(session) == "⏳ Ждёт тебя"


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("profile_id", "line"),
    [("unconfigured", "🧭 Лид думает"), ("agy-a-neon", "🧭 Лид думает · ag-a")],
)
async def test_a_claimed_turn_means_the_lead_is_thinking(
    session: Session, profile_id: str, line: str
) -> None:
    claimed_turn(session, draft_goal(session), profile_id)
    assert await shown(session) == line


@pytest.mark.anyio
async def test_a_sending_inference_names_its_model(session: Session) -> None:
    turn = claimed_turn(session, draft_goal(session), "unconfigured")
    session.add(
        LeadershipInference(
            id=uuid.uuid4(),
            turn_id=turn.id,
            phase="lead",
            profile_id="agy-a-neon",
            profile_revision="1",
            input_hash="0" * 64,
            request={},
            state="sending",
            reservation_id=uuid.uuid4(),
        )
    )
    session.flush()
    assert await shown(session, {"agy-a-neon": "neon·ag-a"}) == "🧭 Лид думает · neon·ag-a"


def test_claude_and_agy_profiles_get_short_labels() -> None:
    profiles = [
        SimpleNamespace(id="claude-a-opus-medium", model="opus"),
        SimpleNamespace(id="agy-a-neon", model="gemini-4-neon"),
    ]
    labels = profile_labels(cast(list[ProviderProfileConfig], profiles))
    assert labels == {"claude-a-opus-medium": "opus·cl-a", "agy-a-neon": "neon·ag-a"}
    assert all(len(f"🧭 Лид думает · {label}") <= 30 for label in labels.values())
