"""Project-lead GitHub repository proposals, branch pushes, and Actions CI checks."""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import Mapping
from pathlib import Path
from typing import Any

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from vuzol.config.settings import GitHubPublisherSettings
from vuzol.discussion.domain import DomainError
from vuzol.leadership.persistence import ManagedGoal
from vuzol.leadership.wakeups import enqueue_goal_wakeup
from vuzol.ops.github_publisher import (
    GITHUB_PUBLISH_DESTINATION,
    GitHubPublishError,
    git_tree_stats,
    resolve_branch_commit,
    scan_git_commits_for_secrets,
    validate_repo_name,
)
from vuzol.storage.models import GitHubRepoRequest, ProjectRemote, TransactionalOutbox
from vuzol.storage.types import DeliveryStatus
from vuzol.storage.unit_of_work import UnitOfWork

_REASON_LIMIT = 500
_DESC_LIMIT = 250


async def _resolve_goal_head(repository: Path | None, goal: ManagedGoal) -> tuple[str, str]:
    if repository is None or not await asyncio.to_thread(repository.is_dir):
        raise DomainError("github_repo_missing", "Project repository directory is unavailable")
    for ref in (goal.integration_branch, "main", "HEAD"):
        if not ref:
            continue
        try:
            sha = await resolve_branch_commit(repository, ref)
            return ref, sha
        except GitHubPublishError:
            continue
    raise DomainError("github_commit_missing", "No git commit found in project repository")


async def propose_github_repo(
    uow: UnitOfWork,
    goal: ManagedGoal,
    payload: Mapping[str, Any],
    *,
    repository: Path | None,
    settings: GitHubPublisherSettings,
) -> GitHubRepoRequest:
    """Validate and store a proposal to create one private GitHub repository."""
    from vuzol.telegram.github_repos import enqueue_github_proposal_card

    if not settings.enabled or not settings.owner.strip():
        raise DomainError("github_publisher_unconfigured", "GitHub publisher is not configured")
    if goal.source_chat_id is None or goal.source_thread_id is None:
        raise DomainError("github_topic_missing", "Project goal has no Telegram topic")

    session = uow.session
    assert session is not None
    existing_remote = await session.scalar(
        select(ProjectRemote).where(ProjectRemote.project_id == goal.project_id)
    )
    if existing_remote is not None and existing_remote.enabled:
        raise DomainError("github_remote_exists", "Project already has a linked GitHub repository")

    try:
        repo_name = validate_repo_name(payload.get("name"))
    except GitHubPublishError as error:
        raise DomainError(error.code, str(error)) from error

    raw_desc = payload.get("description")
    description = " ".join(raw_desc.split())[:_DESC_LIMIT] if isinstance(raw_desc, str) else ""
    raw_reason = payload.get("reason")
    reason = raw_reason.strip() if isinstance(raw_reason, str) else ""
    if not reason or len(reason) > _REASON_LIMIT:
        raise DomainError("github_reason_required", "Valid reason is required")

    ref_used, commit_sha = await _resolve_goal_head(repository, goal)
    assert repository is not None
    try:
        finding = await scan_git_commits_for_secrets(repository, commit_sha)
    except GitHubPublishError as error:
        raise DomainError(error.code, str(error)) from error
    if finding is not None:
        raise DomainError("github_secret_detected", finding)

    commits_count, files_count = await git_tree_stats(repository, commit_sha)

    open_requests = list(
        await session.scalars(
            select(GitHubRepoRequest)
            .where(
                GitHubRepoRequest.project_id == goal.project_id,
                GitHubRepoRequest.state.in_(("proposed", "approved", "running")),
            )
            .with_for_update()
        )
    )
    if any(item.state != "proposed" for item in open_requests):
        raise DomainError("github_repo_pending", "A GitHub repository request is already running")
    for item in open_requests:
        item.state = "cancelled"

    request = GitHubRepoRequest(
        id=uuid.uuid4(),
        project_id=goal.project_id,
        goal_id=goal.id,
        owner_user_id=goal.owner_user_id,
        chat_id=goal.source_chat_id,
        thread_id=goal.source_thread_id,
        repo_name=repo_name,
        description=description,
        reason=reason,
        approved_commit=commit_sha,
        state="proposed",
    )
    session.add(request)
    await session.flush()
    branch_label = "main" if ref_used in {"main", "HEAD"} else "ветка цели (будет main)"
    await enqueue_github_proposal_card(
        uow,
        request,
        owner=settings.owner.strip(),
        commits_count=commits_count,
        files_count=files_count,
        branch_label=branch_label,
    )
    return request


async def push_github_repo(
    uow: UnitOfWork,
    goal: ManagedGoal,
    payload: Mapping[str, Any],
    *,
    repository: Path | None,
    settings: GitHubPublisherSettings,
) -> dict[str, Any]:
    """Queue a secret-checked push of main or ci branch to the linked private GitHub remote."""
    if not settings.enabled:
        raise DomainError("github_publisher_unconfigured", "GitHub publisher is not configured")
    session = uow.session
    assert session is not None
    remote = await session.scalar(
        select(ProjectRemote).where(ProjectRemote.project_id == goal.project_id)
    )
    if remote is None or not remote.enabled:
        raise DomainError("github_remote_missing", "Project has no linked GitHub repository")
    if repository is None or not await asyncio.to_thread(repository.is_dir):
        raise DomainError("github_repo_missing", "Project repository directory is unavailable")

    branch = str(payload.get("branch") or "ci").strip()
    if branch not in {"ci", "main"}:
        raise DomainError("github_branch_invalid", "Target branch must be ci or main")
    # Both targets take the goal's accepted work, as repo creation does: local main may be
    # an old ancestor of what is already on the remote.
    local_ref = goal.integration_branch or "main"
    try:
        commit_sha = await resolve_branch_commit(repository, local_ref)
    except GitHubPublishError:
        commit_sha = await resolve_branch_commit(repository, "main")

    finding = await scan_git_commits_for_secrets(
        repository, commit_sha, since_sha=remote.last_pushed_commit
    )
    if finding is not None:
        raise DomainError("github_secret_detected", finding)

    push_id = uuid.uuid4()
    await uow.outbox.enqueue(
        destination=GITHUB_PUBLISH_DESTINATION,
        operation_type="push_repo",
        entity_type="project_remote",
        entity_id=remote.id,
        idempotency_key=f"gh:push:{remote.id}:{branch}:{commit_sha}:{push_id.hex[:8]}",
        payload={
            "project_id": goal.project_id,
            "goal_id": str(goal.id),
            "remote_id": str(remote.id),
            "branch": branch,
            "commit_sha": commit_sha,
            "chat_id": goal.source_chat_id,
            "thread_id": goal.source_thread_id,
        },
    )
    return {"remote_url": remote.url, "branch": branch, "commit": commit_sha}


async def open_sync_ci(
    session: AsyncSession,
    *,
    remote_id: uuid.UUID,
    goal_id: uuid.UUID | None,
    commit_sha: str,
) -> TransactionalOutbox | None:
    """The poll chain already following this commit for this goal, locked for update."""
    item: TransactionalOutbox | None = await session.scalar(
        select(TransactionalOutbox)
        .where(
            TransactionalOutbox.destination == GITHUB_PUBLISH_DESTINATION,
            TransactionalOutbox.operation_type == "sync_ci",
            TransactionalOutbox.linked_entity_id == remote_id,
            TransactionalOutbox.status.in_((DeliveryStatus.PENDING, DeliveryStatus.LEASED)),
            TransactionalOutbox.payload["commit_sha"].as_string() == commit_sha,
            TransactionalOutbox.payload["goal_id"].as_string()
            == (None if goal_id is None else str(goal_id)),
        )
        .limit(1)
        .with_for_update()
    )
    return item


async def check_github_ci(
    uow: UnitOfWork,
    goal: ManagedGoal,
    payload: Mapping[str, Any],
    *,
    settings: GitHubPublisherSettings,
) -> dict[str, Any]:
    """Queue an immediate GitHub Actions status, log and artifact sync."""
    if not settings.enabled:
        raise DomainError("github_publisher_unconfigured", "GitHub publisher is not configured")
    session = uow.session
    assert session is not None
    remote = await session.scalar(
        select(ProjectRemote).where(ProjectRemote.project_id == goal.project_id)
    )
    if remote is None or not remote.enabled:
        raise DomainError("github_remote_missing", "Project has no linked GitHub repository")
    commit_sha = str(payload.get("commit_sha") or remote.last_pushed_commit or "").strip()
    if not commit_sha:
        raise DomainError("github_commit_missing", "No pushed commit recorded for CI sync")
    if (
        remote.last_ci_status in {"completed", "no_run"}
        and remote.last_pushed_commit == commit_sha
        and remote.last_ci_summary
    ):
        raise DomainError(
            "github_ci_already_synced",
            "CI result for this commit is already in github_remote.last_ci_summary; "
            "do not poll it again: fix the code or the workflow trigger and push a new commit",
        )

    open_item = await open_sync_ci(
        session, remote_id=remote.id, goal_id=goal.id, commit_sha=commit_sha
    )
    if open_item is not None:
        open_item.payload = {**open_item.payload, "notify_owner": True}
        return {"remote_url": remote.url, "commit": commit_sha, "queued": True}

    sync_id = uuid.uuid4()
    await uow.outbox.enqueue(
        destination=GITHUB_PUBLISH_DESTINATION,
        operation_type="sync_ci",
        entity_type="project_remote",
        entity_id=remote.id,
        idempotency_key=f"gh:ci:{remote.id}:{commit_sha}:{sync_id.hex[:8]}",
        payload={
            "project_id": goal.project_id,
            "goal_id": str(goal.id),
            "remote_id": str(remote.id),
            "commit_sha": commit_sha,
            "chat_id": goal.source_chat_id,
            "thread_id": goal.source_thread_id,
            "notify_owner": True,
        },
    )
    return {"remote_url": remote.url, "commit": commit_sha, "queued": True}


async def has_open_github_request(session: AsyncSession, goal_id: uuid.UUID) -> bool:
    return (
        await session.scalar(
            select(GitHubRepoRequest.id)
            .where(
                GitHubRepoRequest.goal_id == goal_id,
                GitHubRepoRequest.state.in_(("proposed", "approved", "running")),
            )
            .limit(1)
        )
        is not None
    )


async def after_owner_cancel(
    factory: async_sessionmaker[AsyncSession], request_id: uuid.UUID
) -> None:
    async with factory() as session:
        request = await session.get(GitHubRepoRequest, request_id)
        goal = await session.get(ManagedGoal, request.goal_id) if request is not None else None
        if goal is not None and goal.lifecycle == "active":
            await enqueue_goal_wakeup(
                session,
                goal_id=goal.id,
                idempotency_key=f"lead:github-repo-cancelled:{request_id}",
                package_id=goal.current_package_id,
                kind="continuation",
            )
            await session.commit()


async def github_context(session: AsyncSession, project_id: str | None) -> dict[str, Any] | None:
    if not project_id:
        return None
    remote = await session.scalar(
        select(ProjectRemote).where(ProjectRemote.project_id == project_id)
    )
    if not isinstance(remote, ProjectRemote):
        remote = None
    raw_requests = await session.scalars(
        select(GitHubRepoRequest)
        .where(GitHubRepoRequest.project_id == project_id)
        .order_by(GitHubRepoRequest.created_at.desc())
        .limit(3)
    )
    requests = [req for req in raw_requests if isinstance(req, GitHubRepoRequest)]
    if remote is None and not requests:
        return None
    return {
        "remote": (
            {
                "url": remote.url,
                "owner": remote.repo_owner,
                "name": remote.repo_name,
                "enabled": remote.enabled,
                "last_pushed_commit": remote.last_pushed_commit,
                "last_ci_run_id": remote.last_ci_run_id,
                "last_ci_status": remote.last_ci_status,
                "last_ci_conclusion": remote.last_ci_conclusion,
                "last_ci_summary": remote.last_ci_summary,
                "last_ci_artifacts": list(remote.last_ci_artifacts or ()),
                "last_error": remote.last_error,
            }
            if remote is not None
            else None
        ),
        "recent_requests": [
            {
                "repo_name": req.repo_name,
                "state": req.state,
                "remote_url": req.remote_url,
                "output": req.output,
            }
            for req in requests
        ],
    }
