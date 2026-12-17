"""Scoped application operations shared by external assistants and MCP.

Transport authentication supplies the grant; tool arguments never supply identity.
Operator-controlled grants may either enumerate specific project sessions or set
``all_projects=True`` for an owner-level assistant. Reads do not create command
receipts or wakeups.
"""

import uuid
from dataclasses import asdict
from typing import Any

from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert as postgres_insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from vuzol.config import ProjectConfig, RegistryError, RuntimeConfiguration
from vuzol.config.models import TopicKind
from vuzol.discussion.service import WorkPackageService
from vuzol.leadership.events import ProjectEventService
from vuzol.leadership.limits import WorkLimits
from vuzol.leadership.persistence import GoalDelegation, ManagedGoal
from vuzol.leadership.provenance import RequestOrigin
from vuzol.leadership.service import goal_card_view
from vuzol.leadership.task_queue import queue_view
from vuzol.storage.models import (
    PlanRevision,
    ProjectDiscussionSession,
    TopicMapping,
    WorkPackage,
)
from vuzol.storage.repositories.discussion import DiscussionRepository
from vuzol.storage.types import DiscussionSessionStatus
from vuzol.storage.unit_of_work import UnitOfWork
from vuzol.workflows.application import Principal


class ProjectAccess(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    user_id: int = Field(gt=0)
    # Explicit existing project -> discussion mapping, selected by the operator.
    projects: dict[str, uuid.UUID] = Field(default_factory=dict)
    all_projects: bool = False
    allow_submit: bool = False
    allow_auto_approve: bool = False
    allow_scout: bool = False


class WorkRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)

    project_id: str = Field(min_length=1, max_length=100)
    request_id: uuid.UUID
    request: str = Field(min_length=1, max_length=20_000)
    scope: str | None = Field(default=None, min_length=1, max_length=40_000)
    criteria: list[str] = Field(default_factory=list, max_length=30)
    work_limits: WorkLimits = Field(default_factory=WorkLimits)
    auto_execute: bool = False
    queue_if_busy: bool = False
    target_node: str | None = Field(default=None, max_length=64)
    worker_profile: str | None = Field(default=None, max_length=100)
    batch_profile: str | None = Field(default=None, max_length=100)
    batch_max_concurrency: int | None = Field(default=None, ge=1, le=64)


class ProjectApplication:
    def __init__(
        self, runtime: RuntimeConfiguration, factory: async_sessionmaker[AsyncSession]
    ) -> None:
        self.runtime, self.factory = runtime, factory

    def resolve_project(self, access: ProjectAccess, project_id: str) -> ProjectConfig:
        if not access.all_projects and project_id not in access.projects:
            raise PermissionError("project_not_available")
        if access.user_id not in self.runtime.settings.allowed_user_ids:
            raise PermissionError("principal_not_available")
        try:
            project = self.runtime.registries.projects.get(project_id)
        except (LookupError, RegistryError):
            raise PermissionError("project_not_available") from None
        if not project.enabled:
            raise PermissionError("project_not_available")
        return project

    def _project(self, access: ProjectAccess, project_id: str) -> None:
        self.resolve_project(access, project_id)

    async def _resolve_session_id(
        self,
        session: AsyncSession,
        access: ProjectAccess,
        project_id: str,
        *,
        create_if_missing: bool = False,
    ) -> uuid.UUID | None:
        explicit = access.projects.get(project_id)
        if explicit is not None:
            return explicit
        if not access.all_projects:
            raise PermissionError("project_not_available")
        allowed_chats = self.runtime.settings.allowed_chat_ids
        existing = await session.scalar(
            select(ProjectDiscussionSession.id)
            .where(
                ProjectDiscussionSession.project_id == project_id,
                ProjectDiscussionSession.status == DiscussionSessionStatus.ACTIVE,
                ProjectDiscussionSession.chat_id.in_(allowed_chats),
            )
            .order_by(ProjectDiscussionSession.created_at.desc())
            .limit(1)
        )
        if existing is not None or not create_if_missing:
            return existing
        topic = next(
            (
                item
                for item in self.runtime.registries.topics.items()
                if item.enabled
                and item.kind is TopicKind.PROJECT
                and item.project_id == project_id
                and item.chat_id in allowed_chats
            ),
            None,
        )
        if topic is None:
            mapping = await session.scalar(
                select(TopicMapping)
                .where(
                    TopicMapping.project_id == project_id,
                    TopicMapping.enabled.is_(True),
                    TopicMapping.chat_id.in_(allowed_chats),
                )
                .order_by(TopicMapping.message_thread_id.desc())
                .limit(1)
            )
            if mapping is None:
                raise PermissionError("project_session_not_available")
            chat_id, thread_id = mapping.chat_id, mapping.message_thread_id
        else:
            chat_id, thread_id = topic.chat_id, topic.message_thread_id
            await session.execute(
                postgres_insert(TopicMapping)
                .values(
                    chat_id=chat_id,
                    message_thread_id=thread_id,
                    topic_kind=TopicKind.PROJECT.value,
                    project_id=project_id,
                    accepts_new_tasks=topic.accepts_new_tasks,
                    default_workflow=topic.default_workflow,
                    enabled=True,
                )
                .on_conflict_do_nothing(index_elements=["chat_id", "message_thread_id"])
            )
        discussions = DiscussionRepository(session)
        existing_id = await discussions.active_session_id(
            chat_id=chat_id, message_thread_id=thread_id
        )
        if existing_id is not None:
            return existing_id
        return await discussions.create_session(
            project_id=project_id, chat_id=chat_id, message_thread_id=thread_id
        )

    async def list_projects(self, access: ProjectAccess) -> list[dict[str, str]]:
        if access.user_id not in self.runtime.settings.allowed_user_ids:
            return []
        candidate_ids = (
            sorted(project.id for project in self.runtime.registries.projects.items())
            if access.all_projects
            else sorted(access.projects)
        )
        projects = []
        for project_id in candidate_ids:
            try:
                project = self.resolve_project(access, project_id)
            except PermissionError:
                continue
            projects.append(
                {
                    "project_id": project_id,
                    "name": project.display_name,
                    "default_branch": project.default_branch,
                }
            )
        return projects

    async def inspect(
        self, access: ProjectAccess, project_id: str, goal_id: uuid.UUID | None = None
    ) -> dict[str, Any]:
        self._project(access, project_id)
        async with self.factory() as session:
            session_id = await self._resolve_session_id(session, access, project_id)
            query = select(ManagedGoal).where(
                ManagedGoal.project_id == project_id,
                ManagedGoal.owner_user_id == access.user_id,
            )
            if session_id is not None:
                query = query.where(ManagedGoal.discussion_session_id == session_id)
            elif not access.all_projects:
                raise PermissionError("project_not_available")
            if goal_id is not None:
                query = query.where(ManagedGoal.id == goal_id)
            goal = await session.scalar(
                query.order_by(ManagedGoal.created_at.desc(), ManagedGoal.id.desc()).limit(1)
            )
            if goal is None:
                if goal_id is not None:
                    raise PermissionError("goal_not_available")
                return {"project_id": project_id, "goal": None}
            delegation = await session.get(GoalDelegation, goal.delegation_id)
            if delegation is None:
                raise PermissionError("goal_not_available")
            return {
                "project_id": project_id,
                "goal": await goal_card_view(session, goal, delegation),
                "request_origin": goal.constraints.get("request_origin"),
            }

    async def get_queue(self, access: ProjectAccess, project_id: str) -> dict[str, Any]:
        self._project(access, project_id)
        async with self.factory() as session:
            return {"project_id": project_id, "queue": await queue_view(session, project_id)}

    async def submit(
        self,
        access: ProjectAccess,
        request: WorkRequest,
        *,
        origin: RequestOrigin | None = None,
        preapproved: bool = False,
        auto_approve_plan: bool = False,
        queue_if_busy: bool = False,
    ) -> dict[str, Any]:
        self._project(access, request.project_id)
        if not access.allow_submit:
            raise PermissionError("submission_not_allowed")
        if request.auto_execute and not access.allow_auto_approve:
            raise PermissionError("auto_approve_not_allowed")
        if any(not item.strip() or len(item) > 4000 for item in request.criteria):
            raise ValueError("criteria_invalid")
        project = self.runtime.registries.projects.get(request.project_id)
        effective_preapproved = preapproved or request.auto_execute
        effective_auto_plan = auto_approve_plan or request.auto_execute
        effective_queue = queue_if_busy or request.queue_if_busy
        execution_defaults: dict[str, Any] | None = None
        if any(
            value is not None
            for value in (
                request.target_node,
                request.worker_profile,
                request.batch_profile,
                request.batch_max_concurrency,
            )
        ):
            from vuzol.leadership.overrides import resolve_step_override

            resolved_override = resolve_step_override(
                target_node=request.target_node,
                worker_profile=request.worker_profile,
                batch_profile=request.batch_profile,
                batch_max_concurrency=request.batch_max_concurrency,
                nodes=self.runtime.settings.execution.nodes,
                profiles=self.runtime.registries.profiles.items(),
            )
            compact = resolved_override.as_compact_dict()
            if compact:
                execution_defaults = compact
        explicit_session_id = access.projects.get(request.project_id)
        async with UnitOfWork(self.factory) as uow:
            if explicit_session_id is not None:
                session_id: uuid.UUID | None = explicit_session_id
            else:
                assert uow.session is not None
                session_id = await self._resolve_session_id(
                    uow.session, access, request.project_id, create_if_missing=True
                )
            if session_id is None:
                raise PermissionError("project_session_not_available")
            submit_kwargs: dict[str, Any] = {}
            if execution_defaults is not None:
                submit_kwargs["execution_defaults"] = execution_defaults
            result = await ProjectEventService(self.runtime).submit_event(
                uow,
                Principal(user_id=access.user_id, ingress_source="api"),
                project_id=project.id,
                session_id=session_id,
                idempotency_key=f"assistant:submit:{request.request_id}",
                text=request.request,
                scope=request.scope,
                criteria=[
                    {"id": f"outcome-{i}", "description": item}
                    for i, item in enumerate(request.criteria, 1)
                ],
                work_limits=request.work_limits.model_dump(exclude_unset=True),
                origin=origin
                or RequestOrigin(
                    channel="api", display_name="API", request_id=str(request.request_id)
                ),
                preapproved=effective_preapproved,
                auto_approve_plan=effective_auto_plan,
                queue_if_busy=effective_queue,
                **submit_kwargs,
            )
        # Receipt is committed before the transport can acknowledge submission.
        return asdict(result)

    async def approve_plan(
        self,
        access: ProjectAccess,
        project_id: str,
        goal_id: uuid.UUID,
        revision_id: uuid.UUID | None = None,
    ) -> dict[str, Any]:
        self._project(access, project_id)
        if not access.allow_submit or not access.allow_auto_approve:
            raise PermissionError("auto_approve_not_allowed")
        async with UnitOfWork(self.factory) as uow:
            assert uow.session is not None
            goal = await uow.session.get(ManagedGoal, goal_id)
            if (
                goal is None
                or goal.project_id != project_id
                or goal.owner_user_id != access.user_id
            ):
                raise PermissionError("goal_not_available")
            if not access.all_projects and goal.discussion_session_id != access.projects.get(
                project_id
            ):
                raise PermissionError("goal_not_available")
            if goal.current_package_id is None:
                raise ValueError("plan_not_found")
            package = await uow.session.get(WorkPackage, goal.current_package_id)
            if package is None or package.head_revision_id is None:
                raise ValueError("plan_not_found")
            target_rev_id = revision_id or package.head_revision_id
            revision = await uow.session.get(PlanRevision, target_rev_id)
            if revision is None or revision.work_package_id != package.id:
                raise ValueError("plan_revision_not_found")
            new_version = await WorkPackageService(uow).approve(
                package_id=package.id,
                revision_number=revision.revision_number,
                h8=revision.content_hash[:8],
                expected_status_generation=package.version,
                user_id=access.user_id,
                content_hash=revision.content_hash,
                scope_revision=goal.scope_revision,
            )
            return {
                "status": "approved",
                "project_id": project_id,
                "goal_id": str(goal.id),
                "package_id": str(package.id),
                "revision_id": str(revision.id),
                "revision_number": revision.revision_number,
                "package_version": new_version,
            }
