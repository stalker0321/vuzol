# ruff: noqa: RUF001
"""The owner's decision on a finished goal: accept it into the project, or ask for more.

Live pilot 2026-10-25: items are accepted by the delegated lead, so the owner's one
decision is the whole goal. Accepting fast-forwards the project's default branch to
the independently reviewed goal head; it never creates a merge commit.
"""

from __future__ import annotations

import uuid
from collections.abc import Mapping
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from vuzol.leadership.evidence import GOAL_HEAD_CHECKER, _current_head, assess_completion
from vuzol.leadership.persistence import LIVE_GOAL_LIFECYCLES, ManagedGoal, ManagedGoalEvidence
from vuzol.storage.models import Event

REWORK_QUESTION = "Что доработать в результате? Опиши одним сообщением."
# Telegram ingress and the worker container have no git and no write access to project
# repositories; the host applier owns them and performs the merge.
GOAL_ACCEPTANCE_DESTINATION = "goal_acceptance"
_REFUSALS = {
    "target_moved": (
        "Не влил в main: main изменился с начала работы. "
        "Нажми «Доработать», чтобы руководитель подтянул изменения."
    ),
    "goal_not_verified": "Не влил в main: результат на ветке больше не совпадает с проверенным.",
    "merge_failed": "Не влил в main: репозиторий проекта занят или изменён вручную.",
}


def acceptance_refusal_text(outcome: str) -> str:
    return _REFUSALS.get(outcome, "Не влил в main: действие уже недоступно.")


async def queue_accept(session: AsyncSession, goal: ManagedGoal, *, user_id: int) -> str:
    """Check what ingress can check and hand the merge to the lead worker."""
    from vuzol.storage.models import TransactionalOutbox
    from vuzol.storage.types import DeliveryStatus

    if goal.owner_user_id != user_id:
        return "goal_not_available"
    if not await acceptance_ready(session, goal):
        return "goal_not_verified"
    session.add(
        TransactionalOutbox(
            destination=GOAL_ACCEPTANCE_DESTINATION,
            operation_type="accept_goal",
            linked_entity_type="managed_goal",
            linked_entity_id=goal.id,
            idempotency_key=f"lead:owner-accept:{goal.id}:{goal.version}",
            payload={"user_id": user_id, "version": goal.version},
            status=DeliveryStatus.PENDING,
        )
    )
    return "accept_queued"


def queue_close(session: AsyncSession, goal: ManagedGoal) -> None:
    """The owner closed the goal: the applier merges whatever work it accepted."""
    from vuzol.storage.models import TransactionalOutbox
    from vuzol.storage.types import DeliveryStatus

    session.add(
        TransactionalOutbox(
            destination=GOAL_ACCEPTANCE_DESTINATION,
            operation_type="close_goal",
            linked_entity_type="managed_goal",
            linked_entity_id=goal.id,
            idempotency_key=f"lead:owner-close:{goal.id}",
            payload={"user_id": goal.owner_user_id},
            status=DeliveryStatus.PENDING,
        )
    )


async def merge_closed_goal(goal: ManagedGoal, repository: Path) -> tuple[str, str | None]:
    """Fast-forward main to the goal branch. Returns an outcome and the merged commit.

    The goal branch holds only results the lead accepted after review and checks.
    """
    from vuzol.execution.git import GitError, LocalGit

    git = LocalGit()
    branch = str(goal.constraints.get("project_default_branch") or "main")
    try:
        head = await git.read_ref(repository, goal.integration_branch)
        if head is None:
            return "nothing", None
        main = await git.read_ref(repository, branch)
        if main is not None and await git.is_ancestor(repository, head, main):
            return "nothing", None
        outcome = await git.fast_forward(repository, branch=branch, commit=head)
    except (GitError, OSError):
        return "merge_failed", head
    return ("target_moved", head) if outcome == "diverged" else ("merged", head)


_CLOSE_NOTICES = {
    "merged": "✅ Цель закрыта, принятая работа влита в main.",
    "nothing": "Цель закрыта. Вливать в main было нечего.",
    "target_moved": (
        "Цель закрыта, но в main не влил: main изменился с начала работы. "
        "Работа сохранена отдельно."
    ),
    "merge_failed": (
        "Цель закрыта, но в main не влил: репозиторий занят или изменён вручную. "
        "Работа сохранена отдельно."
    ),
}


def owner_acceptance(goal: ManagedGoal) -> dict[str, Any] | None:
    raw = goal.constraints.get("owner_acceptance")
    return raw if isinstance(raw, dict) else None


async def acceptance_ready(session: AsyncSession, goal: ManagedGoal) -> bool:
    """A reviewed, completed goal the owner has not accepted yet."""
    if goal.lifecycle != "completed" or owner_acceptance(goal) is not None:
        return False
    return (await assess_completion(session, goal)).satisfied


async def accept_goal(session: AsyncSession, goal: ManagedGoal, *, user_id: int) -> str:
    """Return "accepted" or a refusal reason. The caller holds the goal row lock."""
    from vuzol.execution.git import GitError, LocalGit

    if goal.owner_user_id != user_id:
        return "goal_not_available"
    if owner_acceptance(goal) is not None:
        return "accepted"
    if goal.lifecycle != "completed":
        return "goal_not_finished"
    if not (await assess_completion(session, goal, check_live_head=True)).satisfied:
        return "goal_not_verified"
    head = await _current_head(session, goal, check_live_head=True)
    evidence = await session.scalar(
        select(ManagedGoalEvidence)
        .where(
            ManagedGoalEvidence.goal_id == goal.id,
            ManagedGoalEvidence.scope_revision == goal.scope_revision,
            ManagedGoalEvidence.result_commit == head,
            ManagedGoalEvidence.checker == GOAL_HEAD_CHECKER,
        )
        .limit(1)
    )
    repository = evidence.observation.get("repository_path") if evidence else None
    if head is None or not isinstance(repository, str) or not Path(repository).is_absolute():
        return "goal_not_verified"
    branch = str(goal.constraints.get("project_default_branch") or "main")
    try:
        outcome = await LocalGit().fast_forward(Path(repository), branch=branch, commit=head)
    except (GitError, OSError):
        return "merge_failed"
    if outcome == "diverged":
        return "target_moved"
    goal.constraints = {
        **goal.constraints,
        "owner_acceptance": {
            "commit": head,
            "branch": branch,
            "user_id": user_id,
            "at": datetime.now(UTC).isoformat(),
        },
    }
    goal.version += 1
    session.add(
        Event(
            entity_type="managed_goal",
            entity_id=goal.id,
            event_type="managed_goal.accepted",
            actor_type="user",
            actor_id=str(user_id),
            payload={"commit": head, "branch": branch, "fast_forward": outcome},
        )
    )
    from vuzol.leadership.retrospective import enqueue_retrospective
    from vuzol.ops.github_publisher import GITHUB_PUBLISH_DESTINATION
    from vuzol.storage.models import ProjectRemote, TransactionalOutbox
    from vuzol.storage.types import DeliveryStatus

    await enqueue_retrospective(session, goal, outcome="accepted")
    remote = await session.scalar(
        select(ProjectRemote).where(ProjectRemote.project_id == goal.project_id)
    )
    if remote is not None and remote.enabled:
        session.add(
            TransactionalOutbox(
                destination=GITHUB_PUBLISH_DESTINATION,
                operation_type="push_repo",
                entity_type="project_remote",
                entity_id=remote.id,
                idempotency_key=f"gh:accept:{goal.id}:{head}",
                payload={
                    "project_id": goal.project_id,
                    "goal_id": str(goal.id),
                    "remote_id": str(remote.id),
                    "branch": "main",
                    "commit_sha": head,
                    "chat_id": goal.source_chat_id,
                    "thread_id": goal.source_thread_id,
                },
                status=DeliveryStatus.PENDING,
            )
        )
    return "accepted"


async def request_rework(session: AsyncSession, goal: ManagedGoal, *, user_id: int) -> str:
    """Reopen a finished goal with one owner question; the answer drives the lead."""
    if goal.owner_user_id != user_id:
        return "goal_not_available"
    if goal.lifecycle != "completed" or owner_acceptance(goal) is not None:
        return "goal_not_finished"
    other = await session.scalar(
        select(ManagedGoal.id)
        .where(
            ManagedGoal.project_id == goal.project_id,
            ManagedGoal.id != goal.id,
            ManagedGoal.lifecycle.in_(LIVE_GOAL_LIFECYCLES),
        )
        .limit(1)
    )
    if other is not None:
        return "other_goal_live"
    from vuzol.leadership.service import _enqueue_owner_question

    # The finished head stays reviewed; completion needs new work on top of it.
    goal.constraints = {
        **goal.constraints,
        "rework_from_head": await _current_head(session, goal),
    }
    asked_version = goal.version + 1
    goal.lifecycle = "waiting"
    goal.waiting_reason = "owner"
    goal.wakeup_condition = {
        "kind": "owner",
        "question": REWORK_QUESTION,
        "scope_revision": goal.scope_revision,
        "asked_version": asked_version,
    }
    goal.version = asked_version
    goal.fence_epoch += 1
    session.add(
        Event(
            entity_type="managed_goal",
            entity_id=goal.id,
            event_type="managed_goal.rework_requested",
            actor_type="user",
            actor_id=str(user_id),
            payload={"version": goal.version},
        )
    )
    await _enqueue_owner_question(session, goal, REWORK_QUESTION, asked_version)
    return "rework_requested"


class GoalAcceptanceConsumer:
    """Applier-side consumer: fast-forward main for one queued owner acceptance."""

    def __init__(
        self,
        factory: async_sessionmaker[AsyncSession],
        *,
        owner: str,
        repositories: Mapping[str, Path] | None = None,
    ) -> None:
        self._factory = factory
        self._owner = owner
        self._repositories = dict(repositories or {})

    async def process_one(self) -> bool:
        from vuzol.leadership.fence import lock_project_admission
        from vuzol.leadership.service import enqueue_goal_status
        from vuzol.storage.leasing import claim_outbox_item, complete_outbox_item
        from vuzol.storage.models import TransactionalOutbox
        from vuzol.telegram.projections import enqueue_chat_notice

        async with self._factory.begin() as session:
            token = await claim_outbox_item(
                session,
                owner=self._owner,
                lease_seconds=60,
                allowed_destinations=frozenset({GOAL_ACCEPTANCE_DESTINATION}),
            )
        if token is None:
            return False
        async with self._factory.begin() as session:
            item = await session.get(TransactionalOutbox, token.item_id)
            assert item is not None
            goal = await session.get(ManagedGoal, item.linked_entity_id)
            if goal is not None:
                await lock_project_admission(session, goal.project_id)
                goal = await session.get(ManagedGoal, goal.id, with_for_update=True)
            if goal is not None and item.operation_type == "close_goal":
                await self._close(session, goal, token.item_id)
            elif goal is not None:
                outcome = await accept_goal(
                    session, goal, user_id=int(item.payload.get("user_id", 0))
                )
                if outcome == "accepted":
                    await enqueue_goal_status(session, goal)
                else:
                    await enqueue_chat_notice(
                        session,
                        chat_id=goal.source_chat_id,
                        thread_id=goal.source_thread_id,
                        key=f"lead:accept-refused:{token.item_id}",
                        text=acceptance_refusal_text(outcome),
                    )
            await complete_outbox_item(session, token)
        return True

    async def _close(self, session: AsyncSession, goal: ManagedGoal, item_id: uuid.UUID) -> None:
        from vuzol.telegram.projections import enqueue_chat_notice

        repository = self._repositories.get(goal.project_id)
        if repository is None:
            outcome, commit = "merge_failed", None
        else:
            outcome, commit = await merge_closed_goal(goal, repository)
        if outcome == "merged":
            goal.constraints = {
                **goal.constraints,
                "owner_acceptance": {
                    "commit": commit,
                    "branch": str(goal.constraints.get("project_default_branch") or "main"),
                    "user_id": goal.owner_user_id,
                    "at": datetime.now(UTC).isoformat(),
                    "closed_by_owner": True,
                },
            }
            goal.version += 1
            session.add(
                Event(
                    entity_type="managed_goal",
                    entity_id=goal.id,
                    event_type="managed_goal.closed_into_main",
                    actor_type="user",
                    actor_id=str(goal.owner_user_id),
                    payload={"commit": commit},
                )
            )
        text = _CLOSE_NOTICES[outcome]
        if goal.constraints.get("close_failed_applies"):
            text += " Последний принятый результат не попал в main: применение не завершилось."
        await enqueue_chat_notice(
            session,
            chat_id=goal.source_chat_id,
            thread_id=goal.source_thread_id,
            key=f"lead:close-notice:{item_id}",
            text=text,
        )
