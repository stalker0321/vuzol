"""Unit tests verifying orphaned work packages from terminal goals are auto-reaped."""

from __future__ import annotations

import uuid
from types import SimpleNamespace
from typing import Any, cast
from unittest.mock import AsyncMock, MagicMock

import pytest

from vuzol.discussion.domain import DomainError, PlanDraft, PlanItemDraft, WorkPackageEvent
from vuzol.discussion.service import RevisionResult, WorkPackageService
from vuzol.storage.types import PlanRevisionCreatedBy, WorkPackageStatus


def _plan() -> PlanDraft:
    return PlanDraft(
        title="New goal plan",
        items=(
            PlanItemDraft(
                summary="Implement change",
                goal="Do the requested work cleanly.",
                expected_outcome="Owner gets the change",
                completion_criteria=("Tests pass",),
                allowed_scope="Only targeted files change.",
            ),
        ),
    )


def _uow_for_create_draft(
    *,
    session_id: uuid.UUID,
    project_id: str,
    existing_package: Any,
    existing_goal_lifecycle: str | None,
) -> tuple[WorkPackageService, MagicMock]:
    uow = MagicMock()
    uow.session = MagicMock()
    uow.session.flush = AsyncMock()
    uow.session.get = AsyncMock(return_value=existing_package)
    uow.session.scalar = AsyncMock(return_value=existing_goal_lifecycle)

    discussion = SimpleNamespace(
        id=session_id,
        project_id=project_id,
        active_work_package_id=existing_package.id if existing_package else None,
    )
    uow.discussions.get_session = AsyncMock(return_value=discussion)

    async def _active_package_id(*, session_id: uuid.UUID) -> uuid.UUID | None:
        if existing_package is not None and existing_package.status in {
            WorkPackageStatus.DRAFT,
            WorkPackageStatus.APPROVED,
            WorkPackageStatus.RUNNING,
            WorkPackageStatus.PAUSED,
        }:
            return cast(uuid.UUID, existing_package.id)
        return None

    uow.work_packages.active_package_id = AsyncMock(side_effect=_active_package_id)
    new_pkg_id = uuid.uuid4()
    uow.work_packages.add_package = AsyncMock(return_value=new_pkg_id)

    service = WorkPackageService(cast(Any, uow))
    service.is_duplicate_terminal_plan = AsyncMock(return_value=False)  # type: ignore[method-assign]
    service._event = AsyncMock(return_value=uuid.uuid4())  # type: ignore[method-assign]
    service._create_revision = AsyncMock(  # type: ignore[method-assign]
        return_value=RevisionResult(
            package_id=new_pkg_id,
            revision_id=uuid.uuid4(),
            revision_number=1,
            content_hash="abc123",
            status_generation=1,
        )
    )
    return service, uow


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("pkg_status", "goal_lifecycle"),
    [
        (WorkPackageStatus.PAUSED, "cancelled"),
        (WorkPackageStatus.RUNNING, "cancelled"),
        (WorkPackageStatus.PAUSED, "completed"),
    ],
)
async def test_create_draft_reaps_orphaned_package_from_terminal_goal(
    pkg_status: WorkPackageStatus,
    goal_lifecycle: str,
) -> None:
    session_id = uuid.uuid4()
    old_goal_id = uuid.uuid4()
    new_goal_id = uuid.uuid4()
    old_pkg = SimpleNamespace(
        id=uuid.uuid4(),
        session_id=session_id,
        managed_goal_id=old_goal_id,
        status=pkg_status,
        pause_reason="user",
        version=2,
    )
    service, uow = _uow_for_create_draft(
        session_id=session_id,
        project_id="pharos",
        existing_package=old_pkg,
        existing_goal_lifecycle=goal_lifecycle,
    )

    result = await service.create_draft(
        session_id=session_id,
        project_id="pharos",
        plan=_plan(),
        created_by=PlanRevisionCreatedBy.PLANNER_MODEL,
        actor_type="agent",
        managed_goal_id=new_goal_id,
    )

    assert old_pkg.status is WorkPackageStatus.STOPPED
    assert old_pkg.pause_reason is None
    assert old_pkg.version == 3
    discussion = await uow.discussions.get_session()
    assert discussion.active_work_package_id == result.package_id
    uow.session.flush.assert_awaited_once()
    service._event.assert_any_await(  # type: ignore[attr-defined]
        old_pkg.id,
        WorkPackageEvent.PACKAGE_STOPPED,
        "system",
        previous_state=pkg_status.value,
        new_state="stopped",
        payload={
            "reason": "orphaned_terminal_goal",
            "status_generation": 3,
            "managed_goal_id": str(old_goal_id),
        },
    )


@pytest.mark.anyio
async def test_create_draft_rejects_live_package_from_active_goal() -> None:
    session_id = uuid.uuid4()
    old_pkg = SimpleNamespace(
        id=uuid.uuid4(),
        session_id=session_id,
        managed_goal_id=uuid.uuid4(),
        status=WorkPackageStatus.RUNNING,
        pause_reason=None,
        version=1,
    )
    service, _uow = _uow_for_create_draft(
        session_id=session_id,
        project_id="pharos",
        existing_package=old_pkg,
        existing_goal_lifecycle="active",
    )

    with pytest.raises(DomainError, match="active_package_exists"):
        await service.create_draft(
            session_id=session_id,
            project_id="pharos",
            plan=_plan(),
            created_by=PlanRevisionCreatedBy.PLANNER_MODEL,
            actor_type="agent",
            managed_goal_id=uuid.uuid4(),
        )

    assert old_pkg.status is WorkPackageStatus.RUNNING
