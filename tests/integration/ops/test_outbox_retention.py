"""Delivered outbox rows and quarantined files in a real retention sweep."""

import os
import uuid
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from tests.integration.storage.helpers import storage

from vuzol.config.settings import RetentionDefaults
from vuzol.leadership.persistence import GoalDelegation, ManagedGoal
from vuzol.ops import retention
from vuzol.ops.retention import RetentionOutcome, RetentionSweeper, RetentionSweepMode
from vuzol.storage.models import (
    ConversationTurn,
    ExternalInbox,
    ProjectDiscussionSession,
    TelegramIntakeMessage,
    TransactionalOutbox,
)
from vuzol.storage.types import (
    ConversationTurnRole,
    ConversationTurnSource,
    DeliveryStatus,
    DiscussionSessionStatus,
    InteractionMode,
)

pytestmark = [pytest.mark.postgresql, pytest.mark.anyio]
Factory = async_sessionmaker[AsyncSession]
OLD = timedelta(days=91)


@pytest.fixture
def anyio_backend() -> str:
    return "asyncio"


@pytest.fixture
async def factory(postgres_dsn: str) -> AsyncIterator[Factory]:
    engine, sessions = storage(postgres_dsn)
    yield sessions
    await engine.dispose()


def _outbox(
    key: str,
    *,
    age: timedelta = OLD,
    status: DeliveryStatus = DeliveryStatus.DELIVERED,
    destination: str = "telegram",
    linked: uuid.UUID | None = None,
    role: str | None = None,
) -> TransactionalOutbox:
    at = datetime.now(UTC) - age
    return TransactionalOutbox(
        destination=destination,
        operation_type="send_message",
        linked_entity_type="fixture",
        linked_entity_id=linked or uuid.uuid4(),
        idempotency_key=key,
        payload={"projection_role": role} if role else {},
        status=status,
        created_at=at,
        delivered_at=at if status is DeliveryStatus.DELIVERED else None,
    )


async def _sweep(
    factory: Factory, tmp_path: Path, *, apply: bool = True, batch_size: int = 1_000
) -> list[tuple[str, RetentionOutcome, dict[str, object]]]:
    """The actions about outbox rows and quarantined files."""
    roots = {name: tmp_path / name for name in ("worktrees", "artifacts", "repos")}
    for root in roots.values():
        root.mkdir(exist_ok=True)
    report = await RetentionSweeper(
        factory,
        worktree_root=roots["worktrees"],
        artifact_root=roots["artifacts"],
        repository_root=roots["repos"],
        retention=RetentionDefaults(delivered_outbox_batch_size=batch_size),
        owner="test-retention",
    ).run(mode=RetentionSweepMode.APPLY if apply else RetentionSweepMode.DRY_RUN)
    assert report.lock_acquired and not report.failure_count
    return [
        (action.resource_type, action.outcome, action.detail)
        for action in report.actions
        if action.resource_type in {"outbox", "quarantine"}
    ]


async def _keys(factory: Factory) -> set[str]:
    async with factory() as session:
        return set(await session.scalars(select(TransactionalOutbox.idempotency_key)))


async def test_only_old_delivered_rows_go(factory: Factory, tmp_path: Path) -> None:
    others = [status for status in DeliveryStatus if status is not DeliveryStatus.DELIVERED]
    async with factory.begin() as session:
        session.add_all(
            [
                _outbox("old"),
                _outbox("recent", age=timedelta(days=89)),
                # Its delivery time was never recorded.
                _outbox("undated"),
                *(_outbox(status.value, status=status) for status in others),
            ]
        )
        await session.flush()
        await session.execute(
            update(TransactionalOutbox)
            .where(TransactionalOutbox.idempotency_key == "undated")
            .values(delivered_at=None)
        )
    before = await _keys(factory)
    assert await _sweep(factory, tmp_path, apply=False) == [
        ("outbox", RetentionOutcome.WOULD_CLEAN, {"rows": 1})
    ]
    assert await _keys(factory) == before
    assert await _sweep(factory, tmp_path) == [("outbox", RetentionOutcome.CLEANED, {"rows": 1})]
    assert await _keys(factory) == before - {"old"}
    assert await _sweep(factory, tmp_path) == []


async def test_a_sweep_works_in_a_bounded_number_of_batches(
    factory: Factory, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(retention, "OUTBOX_MAX_BATCHES", 2)
    async with factory.begin() as session:
        session.add_all([_outbox(f"r{n}", age=OLD + timedelta(days=n)) for n in range(5)])
    [action] = await _sweep(factory, tmp_path, batch_size=2)
    assert action[2] == {"rows": 4}
    assert await _keys(factory) == {"r0"}  # The oldest went first.
    [action] = await _sweep(factory, tmp_path, batch_size=2)
    assert action[2] == {"rows": 1}


async def test_a_locked_row_is_left_for_the_next_sweep(factory: Factory, tmp_path: Path) -> None:
    async with factory.begin() as session:
        session.add_all([_outbox("locked"), _outbox("free")])
    async with factory.begin() as session:
        await session.scalar(
            select(TransactionalOutbox)
            .where(TransactionalOutbox.idempotency_key == "locked")
            .with_for_update()
        )
        await _sweep(factory, tmp_path)
    assert await _keys(factory) == {"locked"}


async def _discussion(
    session: AsyncSession, number: int, status: DiscussionSessionStatus
) -> tuple[uuid.UUID, uuid.UUID, uuid.UUID]:
    """A session with an owner's message and a reply; ids of session, intake and reply."""
    discussion = ProjectDiscussionSession(
        project_id=f"project-{number}", chat_id=-100, message_thread_id=number, status=status
    )
    inbox = ExternalInbox(
        source="telegram", consumer="fixture", external_event_id=str(number), payload_hash="a" * 64
    )
    session.add(inbox)
    await session.flush()
    intake = TelegramIntakeMessage(
        inbox_id=inbox.id,
        chat_id=-100,
        message_thread_id=number,
        message_id=number,
        user_id=1,
        original_text="question",
    )
    session.add_all([discussion, intake])
    await session.flush()
    turns = [
        ConversationTurn(
            session_id=discussion.id,
            ordinal=ordinal,
            role=role,
            source=source,
            intake_message_id=intake_id,
            content="words",
            content_hash="a" * 64,
            classifier_mode=InteractionMode.DISCUSSION,
        )
        for ordinal, role, source, intake_id in (
            (1, ConversationTurnRole.USER, ConversationTurnSource.TELEGRAM_USER, intake.id),
            (2, ConversationTurnRole.ASSISTANT, ConversationTurnSource.MODEL, None),
        )
    ]
    session.add_all(turns)
    await session.flush()
    return discussion.id, intake.id, turns[1].id


async def test_rows_still_looked_up_are_kept(factory: Factory, tmp_path: Path) -> None:
    async with factory.begin() as session:
        for number, (goal_state, discussion_state) in enumerate(
            (
                ("waiting", DiscussionSessionStatus.ACTIVE),
                ("parked", DiscussionSessionStatus.ACTIVE),
                ("completed", DiscussionSessionStatus.ARCHIVED),
            ),
            start=1,
        ):
            discussion, intake, reply = await _discussion(session, number, discussion_state)
            delegation = GoalDelegation(
                project_id=f"project-{number}",
                owner_user_id=1,
                agent_principal_id="agent:lead",
                policy_revision="a" * 64,
                integration_branch="b",
            )
            session.add(delegation)
            await session.flush()
            goal = ManagedGoal(
                project_id=f"project-{number}",
                owner_user_id=1,
                discussion_session_id=discussion,
                delegation_id=delegation.id,
                original_request="x",
                scope_text="x",
                lifecycle=goal_state,
                integration_branch="b",
            )
            session.add(goal)
            await session.flush()
            session.add_all(
                [
                    _outbox(f"goal-{goal_state}", destination="project_lead", linked=goal.id),
                    _outbox(f"message-{goal_state}", linked=intake),
                    _outbox(f"reply-{goal_state}", linked=reply),
                ]
            )
        session.add_all(
            [
                _outbox("dream", destination="project_dream"),
                _outbox("todos", role="td:1"),
                _outbox("memory", role="lm:1"),
                _outbox("question", role="lq:1:2"),
                _outbox("status", role="ls:1"),
            ]
        )
    [action] = await _sweep(factory, tmp_path)
    assert action[2] == {"rows": 4}
    assert await _keys(factory) == {
        *(
            f"{kind}-{state}"
            for kind in ("goal", "message", "reply")
            for state in ("waiting", "parked")
        ),
        "dream",
        "todos",
        "memory",
        "question",
    }


async def test_old_quarantine_goes_and_a_new_orphan_stays(factory: Factory, tmp_path: Path) -> None:
    artifacts = tmp_path / "artifacts"
    old = artifacts / ".quarantine" / uuid.uuid4().hex / "old.bin"
    old.parent.mkdir(parents=True)
    old.write_bytes(b"x" * 7)
    # Quarantined by this very sweep: however old the file is, its 60 days begin now.
    orphan = artifacts / "orphan.bin"
    orphan.write_bytes(b"orphan")
    for path in (old, old.parent, orphan):
        os.utime(path, (0, 0))
    assert await _sweep(factory, tmp_path, apply=False) == [
        ("quarantine", RetentionOutcome.WOULD_CLEAN, {"files": 1, "bytes": 7})
    ]
    assert old.exists() and orphan.exists()
    assert await _sweep(factory, tmp_path) == [
        ("quarantine", RetentionOutcome.CLEANED, {"files": 1, "bytes": 7})
    ]
    assert not old.parent.exists()
    assert [path.name for path in (artifacts / ".quarantine").glob("*/*")] == ["orphan.bin"]
