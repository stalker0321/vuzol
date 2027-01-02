"""Dedicated host worker for private GitHub publishing and Actions CI sync."""
# ruff: noqa: RUF001

from __future__ import annotations

import asyncio
import os
import signal
import socket
import uuid
from contextlib import suppress
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from vuzol.config import RuntimeConfiguration, get_runtime_configuration
from vuzol.config.settings import GitHubPublisherSettings
from vuzol.leadership.github import open_sync_ci
from vuzol.leadership.wakeups import enqueue_goal_wakeup
from vuzol.observability import configure_logging, get_logger
from vuzol.ops.github_publisher import (
    GITHUB_PUBLISH_DESTINATION,
    ActionsSyncResult,
    GitHubApiClient,
    GitHubPublishError,
    GitHubRepoUnknownError,
    repo_has_workflows,
    scan_git_commits_for_secrets,
)
from vuzol.storage import create_engine, create_session_factory, resolve_database_dsn
from vuzol.storage.leasing import (
    claim_outbox_item,
    complete_outbox_item,
    dead_letter_outbox_item,
    defer_outbox_item,
    retry_outbox_item,
)
from vuzol.storage.migration_preflight import require_migration_head
from vuzol.storage.models import GitHubRepoRequest, ProjectRemote, TransactionalOutbox
from vuzol.storage.records import OutboxLeaseToken
from vuzol.storage.types import DeliveryStatus
from vuzol.telegram.projections import enqueue_chat_notice, telegram_html

_MAX_CI_POLLS = 45
# No run at all after ~2 minutes means no workflow is triggered by this push.
_MAX_NO_RUN_POLLS = 5
_CI_POLL_DELAY_SECONDS = 20.0
_LEASE_SECONDS = 180


class GitHubPublisherConsumer:
    """Claim one github_publish outbox item, execute GitHub/git work, record results."""

    def __init__(
        self,
        factory: async_sessionmaker[AsyncSession],
        runtime: RuntimeConfiguration,
        *,
        owner: str,
        client: GitHubApiClient | None = None,
    ) -> None:
        self._factory = factory
        self._runtime = runtime
        self._settings: GitHubPublisherSettings = runtime.settings.github_publisher
        self._owner = owner
        self._client = client or GitHubApiClient(
            api_base_url=self._settings.api_base_url,
            token_file=self._settings.token_file,
        )
        self._logger = get_logger(__name__)

    def _repo_path(self, project_id: str) -> Path:
        configured = next(
            (
                p.repository_path
                for p in self._runtime.registries.projects.items()
                if p.id == project_id
            ),
            None,
        )
        if configured is not None:
            return configured
        return self._runtime.settings.repository_root / project_id

    async def process_one(self) -> bool:
        if not self._settings.enabled:
            return False
        if self._client._token is None and not await asyncio.to_thread(
            self._settings.token_file.is_file
        ):
            return False

        async with self._factory.begin() as session:
            token = await claim_outbox_item(
                session,
                owner=self._owner,
                lease_seconds=_LEASE_SECONDS,
                allowed_destinations=frozenset({GITHUB_PUBLISH_DESTINATION}),
            )
            if token is None:
                return False
            item = await session.get(TransactionalOutbox, token.item_id)
            assert item is not None
            op = item.operation_type
            payload = dict(item.payload)
            attempt_count = item.attempt_count

        if op == "create_and_push":
            await self._handle_create_and_push(token, payload)
        elif op == "push_repo":
            await self._handle_push_repo(token, payload, attempt_count=attempt_count)
        elif op == "sync_ci":
            await self._handle_sync_ci(token, payload)
        else:
            async with self._factory.begin() as session:
                await dead_letter_outbox_item(
                    session, token, error_category="unsupported_github_op"
                )
        return True

    async def _handle_create_and_push(
        self, token: OutboxLeaseToken, payload: dict[str, Any]
    ) -> None:
        request_id = uuid.UUID(str(payload["request_id"]))
        async with self._factory.begin() as session:
            request = await session.get(GitHubRepoRequest, request_id, with_for_update=True)
            if request is None or request.state not in {"approved", "running"}:
                await complete_outbox_item(session, token)
                return
            request.state = "running"
            repo_name = request.repo_name
            description = request.description
            commit_sha = request.approved_commit
            project_id = request.project_id
            goal_id = request.goal_id
            chat_id = request.chat_id
            thread_id = request.thread_id
            card_message_id = request.card_message_id

        repo_path = self._repo_path(project_id)
        try:
            finding = await scan_git_commits_for_secrets(repo_path, commit_sha)
            if finding is not None:
                raise GitHubPublishError("github_secret_detected", finding)
            created = await self._client.create_private_repo(
                self._settings.owner,
                repo_name,
                description,
                is_org=self._settings.is_org,
                request_id=request_id,
            )
            remote_id = int(created["id"]) if created.get("id") is not None else None
            clone_url = str(created["clone_url"])
            html_url = str(created.get("html_url") or clone_url.removesuffix(".git"))
            await self._client.push_commit(repo_path, clone_url, commit_sha, branch="main")
            has_wf = await repo_has_workflows(repo_path, commit_sha)
        except GitHubRepoUnknownError as error:
            await self._finish_create_failure(
                token, request_id, state="unknown", message=str(error), retry=False
            )
            return
        except GitHubPublishError as error:
            retry = error.code == "github_api_failed"
            await self._finish_create_failure(
                token,
                request_id,
                state="failed",
                message=str(error),
                retry=retry,
                error_code=error.code,
            )
            return

        now = datetime.now(UTC)
        async with self._factory.begin() as session:
            request = await session.get(GitHubRepoRequest, request_id, with_for_update=True)
            if request is not None:
                request.state = "succeeded"
                request.remote_id = remote_id
                request.remote_url = html_url
                request.finished_at = now
                request.output = f"Создан приватный репозиторий и отправлен коммит {commit_sha[:7]}"
            remote = await session.scalar(
                select(ProjectRemote).where(ProjectRemote.project_id == project_id)
            )
            if remote is None:
                remote = ProjectRemote(
                    id=uuid.uuid4(),
                    project_id=project_id,
                    provider="github",
                    repo_owner=self._settings.owner,
                    repo_name=repo_name,
                    remote_id=remote_id,
                    url=html_url,
                    enabled=True,
                    last_pushed_commit=commit_sha,
                    last_pushed_at=now,
                    last_error=None,
                )
                session.add(remote)
            else:
                remote.repo_owner = self._settings.owner
                remote.repo_name = repo_name
                remote.remote_id = remote_id
                remote.url = html_url
                remote.enabled = True
                remote.last_pushed_commit = commit_sha
                remote.last_pushed_at = now
                remote.last_error = None
            await session.flush()

            await _edit_or_send_card(
                session,
                chat_id=chat_id,
                thread_id=thread_id,
                message_id=card_message_id,
                key=f"telegram:github_repo:{request_id}:succeeded",
                html=(
                    f"✅ <b>Приватный репозиторий готов</b>\n"
                    f"🔗 {telegram_html(html_url)}\n"
                    f"Отправлен коммит <code>{telegram_html(commit_sha[:7])}</code> в main."
                ),
            )
            if has_wf:
                await _enqueue_sync_ci(
                    session,
                    project_id=project_id,
                    goal_id=goal_id,
                    remote_id=remote.id,
                    commit_sha=commit_sha,
                    chat_id=chat_id,
                    thread_id=thread_id,
                    delay_seconds=_CI_POLL_DELAY_SECONDS,
                )
            await enqueue_goal_wakeup(
                session,
                goal_id=goal_id,
                idempotency_key=f"lead:github-publish:{request_id}",
                package_id=None,
                kind="github_publish_finished",
                extra={"github_result": "created", "url": html_url, "commit": commit_sha},
            )
            await complete_outbox_item(session, token)

    async def _finish_create_failure(
        self,
        token: OutboxLeaseToken,
        request_id: uuid.UUID,
        *,
        state: str,
        message: str,
        retry: bool,
        error_code: str = "github_create_failed",
    ) -> None:
        async with self._factory.begin() as session:
            request = await session.get(GitHubRepoRequest, request_id, with_for_update=True)
            if retry:
                await retry_outbox_item(
                    session, token, delay_seconds=30.0, error_category=error_code
                )
                return
            if request is not None:
                request.state = state
                request.finished_at = datetime.now(UTC)
                request.output = message[:1500]
                await _edit_or_send_card(
                    session,
                    chat_id=request.chat_id,
                    thread_id=request.thread_id,
                    message_id=request.card_message_id,
                    key=f"telegram:github_repo:{request_id}:{state}",
                    html=(
                        f"❌ <b>Не удалось создать репозиторий</b>\n{telegram_html(message[:500])}"
                    ),
                )
                await enqueue_goal_wakeup(
                    session,
                    goal_id=request.goal_id,
                    idempotency_key=f"lead:github-publish-failed:{request_id}",
                    package_id=None,
                    kind="github_publish_finished",
                    extra={"github_result": state, "error": message[:300]},
                )
            await dead_letter_outbox_item(session, token, error_category=error_code)

    async def _handle_push_repo(
        self, token: OutboxLeaseToken, payload: dict[str, Any], *, attempt_count: int
    ) -> None:
        remote_id = uuid.UUID(str(payload["remote_id"]))
        project_id = str(payload["project_id"])
        commit_sha = str(payload["commit_sha"])
        branch = str(payload.get("branch") or "main")
        goal_id_raw = payload.get("goal_id")
        goal_id = uuid.UUID(str(goal_id_raw)) if goal_id_raw else None

        async with self._factory.begin() as session:
            remote = await session.get(ProjectRemote, remote_id)
            if remote is None or not remote.enabled:
                await complete_outbox_item(session, token)
                return
            clone_url = f"{remote.url.rstrip('/')}.git"
            last_pushed = remote.last_pushed_commit

        repo_path = self._repo_path(project_id)
        try:
            finding = await scan_git_commits_for_secrets(
                repo_path, commit_sha, since_sha=last_pushed
            )
            if finding is not None:
                raise GitHubPublishError("github_secret_detected", finding)
            await self._client.push_commit(repo_path, clone_url, commit_sha, branch=branch)
            has_wf = await repo_has_workflows(repo_path, commit_sha)
        except GitHubPublishError as error:
            terminal = (
                error.code
                in {
                    "github_secret_detected",
                    "remote_diverged",
                    "github_auth_failed",
                    "github_token_missing",
                    "github_branch_invalid",
                }
                or attempt_count >= 4
            )
            async with self._factory.begin() as session:
                remote = await session.get(ProjectRemote, remote_id, with_for_update=True)
                if remote is not None:
                    remote.last_error = f"на GitHub отстаёт: {error}"[:1000]
                if not terminal:
                    await retry_outbox_item(
                        session, token, delay_seconds=30.0, error_category=error.code
                    )
                    return
                chat_id = payload.get("chat_id")
                thread_id = payload.get("thread_id")
                if chat_id and thread_id is not None:
                    await enqueue_chat_notice(
                        session,
                        chat_id=int(chat_id),
                        thread_id=int(thread_id),
                        key=f"lead:gh-push-err:{token.item_id}",
                        text=f"⚠️ Не удалось отправить код на GitHub: {error}",
                    )
                await dead_letter_outbox_item(session, token, error_category=error.code)
            return

        now = datetime.now(UTC)
        async with self._factory.begin() as session:
            remote = await session.get(ProjectRemote, remote_id, with_for_update=True)
            if remote is not None:
                remote.last_pushed_commit = commit_sha
                remote.last_pushed_at = now
                remote.last_error = None
                if has_wf:
                    remote.last_ci_status = "queued"
                    remote.last_ci_conclusion = None
                    remote.last_ci_summary = f"Ожидаю GitHub Actions для {commit_sha[:7]}…"
                    remote.last_ci_artifacts = []
            chat_id = payload.get("chat_id")
            thread_id = payload.get("thread_id")
            if has_wf:
                await _enqueue_sync_ci(
                    session,
                    project_id=project_id,
                    goal_id=goal_id,
                    remote_id=remote_id,
                    commit_sha=commit_sha,
                    chat_id=int(chat_id) if chat_id else None,
                    thread_id=int(thread_id) if thread_id is not None else None,
                    delay_seconds=_CI_POLL_DELAY_SECONDS,
                )
            if goal_id is not None and branch == "ci":
                await enqueue_goal_wakeup(
                    session,
                    goal_id=goal_id,
                    idempotency_key=f"lead:gh-push:{token.item_id}",
                    package_id=None,
                    kind="github_publish_finished",
                    extra={
                        "github_result": "pushed",
                        "branch": branch,
                        "commit": commit_sha,
                        "has_workflows": has_wf,
                    },
                )
            await complete_outbox_item(session, token)

    async def _handle_sync_ci(self, token: OutboxLeaseToken, payload: dict[str, Any]) -> None:
        remote_id = uuid.UUID(str(payload["remote_id"]))
        project_id = str(payload["project_id"])
        commit_sha = str(payload["commit_sha"])
        poll_count = int(payload.get("poll_count", 0))
        goal_id_raw = payload.get("goal_id")
        goal_id = uuid.UUID(str(goal_id_raw)) if goal_id_raw else None

        async with self._factory.begin() as session:
            remote = await session.get(ProjectRemote, remote_id)
            if remote is None or not remote.enabled:
                await complete_outbox_item(session, token)
                return
            repo_owner = remote.repo_owner
            repo_name = remote.repo_name

        try:
            sync = await self._client.sync_actions_run(
                repo_owner,
                repo_name,
                commit_sha=commit_sha,
                data_root=self._runtime.settings.execution.data_root,
                project_id=project_id,
                artifact_max_bytes=self._settings.artifact_max_bytes,
            )
        except GitHubPublishError as error:
            async with self._factory.begin() as session:
                await retry_outbox_item(
                    session, token, delay_seconds=30.0, error_category=error.code
                )
            return

        max_polls = _MAX_NO_RUN_POLLS if sync.run_id is None else _MAX_CI_POLLS
        if sync.status != "completed" and poll_count < max_polls:
            async with self._factory.begin() as session:
                row = await session.get(TransactionalOutbox, token.item_id, with_for_update=True)
                if row is not None:
                    row.payload = {**row.payload, "poll_count": poll_count + 1}
                remote = await session.get(ProjectRemote, remote_id, with_for_update=True)
                if remote is not None:
                    remote.last_ci_run_id = sync.run_id
                    remote.last_ci_status = sync.status
                await defer_outbox_item(
                    session,
                    token,
                    delay_seconds=_CI_POLL_DELAY_SECONDS,
                    reason="github_ci_running",
                )
            return

        await self._record_ci_result(
            token, remote_id=remote_id, goal_id=goal_id, payload=payload, sync=sync
        )

    async def _record_ci_result(
        self,
        token: OutboxLeaseToken,
        *,
        remote_id: uuid.UUID,
        goal_id: uuid.UUID | None,
        payload: dict[str, Any],
        sync: ActionsSyncResult,
    ) -> None:
        summary = sync.summary
        if sync.status == "completed":
            final_status = sync.status
        elif sync.run_id is None:
            final_status = "no_run"
            summary = (
                "GitHub Actions не запустил ни одного workflow для коммита "
                f"{str(payload['commit_sha'])[:7]}. Вероятнее всего, ветки ci нет в "
                "on.push.branches в .github/workflows/*.yml: добавьте ci "
                "(branches: [main, ci]) и отправьте новый коммит."
            )
        else:
            final_status = "timeout"
        async with self._factory.begin() as session:
            remote = await session.get(ProjectRemote, remote_id, with_for_update=True)
            changed = remote is None or (
                remote.last_ci_run_id,
                remote.last_ci_status,
                remote.last_ci_conclusion,
            ) != (sync.run_id, final_status, sync.conclusion)
            if remote is not None:
                remote.last_ci_run_id = sync.run_id
                remote.last_ci_status = final_status
                remote.last_ci_conclusion = sync.conclusion
                remote.last_ci_summary = summary
                remote.last_ci_artifacts = list(sync.artifacts)
            chat_id = payload.get("chat_id")
            thread_id = payload.get("thread_id")
            if (
                changed
                and chat_id
                and thread_id is not None
                and (
                    sync.artifacts
                    or sync.conclusion not in {None, "success"}
                    or payload.get("notify_owner")
                )
            ):
                if sync.conclusion == "success":
                    msg = f"✅ GitHub Actions завершился успешно ({len(sync.artifacts)} арт.)."
                elif final_status == "no_run":
                    msg = (
                        "⚠️ GitHub Actions не запустил ни одного workflow для отправленного "
                        f"коммита {str(payload['commit_sha'])[:7]}. Скорее всего, в "
                        ".github/workflows не настроен запуск для этой ветки (ci)."
                    )
                elif final_status == "timeout":
                    msg = "⏳ Сборка GitHub Actions идёт слишком долго — проверь статус чуть позже."
                else:
                    msg = (
                        "❌ GitHub Actions завершился с ошибкой "
                        f"({sync.conclusion or final_status})."
                    )
                await enqueue_chat_notice(
                    session,
                    chat_id=int(chat_id),
                    thread_id=int(thread_id),
                    key=f"lead:gh-ci:{token.item_id}",
                    text=msg,
                )
            if goal_id is not None:
                # One wakeup per run result, however many chains observed it.
                run_key = sync.run_id or payload["commit_sha"]
                result_key = sync.conclusion or final_status
                await enqueue_goal_wakeup(
                    session,
                    goal_id=goal_id,
                    idempotency_key=f"lead:gh-ci:{goal_id}:{run_key}:{result_key}",
                    package_id=None,
                    kind="github_ci_finished",
                    extra={
                        "run_id": sync.run_id,
                        "status": final_status,
                        "conclusion": sync.conclusion,
                        "artifacts": list(sync.artifacts),
                    },
                )
            await complete_outbox_item(session, token)


async def _edit_or_send_card(
    session: AsyncSession,
    *,
    chat_id: int,
    thread_id: int,
    message_id: int | None,
    key: str,
    html: str,
) -> None:
    session.add(
        TransactionalOutbox(
            destination="telegram",
            operation_type="send_message",
            linked_entity_type="github_repo_request",
            linked_entity_id=uuid.uuid4(),
            idempotency_key=key,
            payload={
                "role": "project_model_picker",
                "chat_id": chat_id,
                "message_thread_id": thread_id,
                "message_id": message_id,
                "html": html,
                "callback_buttons": (),
            },
        )
    )
    await session.flush()


async def _enqueue_sync_ci(
    session: AsyncSession,
    *,
    project_id: str,
    goal_id: uuid.UUID | None,
    remote_id: uuid.UUID,
    commit_sha: str,
    chat_id: int | None,
    thread_id: int | None,
    delay_seconds: float,
) -> None:
    if await open_sync_ci(session, remote_id=remote_id, goal_id=goal_id, commit_sha=commit_sha):
        return
    key = f"gh:ci-auto:{remote_id}:{commit_sha}:{uuid.uuid4().hex[:8]}"
    session.add(
        TransactionalOutbox(
            destination=GITHUB_PUBLISH_DESTINATION,
            operation_type="sync_ci",
            linked_entity_type="project_remote",
            linked_entity_id=remote_id,
            idempotency_key=key,
            payload={
                "project_id": project_id,
                "goal_id": None if goal_id is None else str(goal_id),
                "remote_id": str(remote_id),
                "commit_sha": commit_sha,
                "chat_id": chat_id,
                "thread_id": thread_id,
                "poll_count": 0,
            },
            status=DeliveryStatus.PENDING,
            available_at=datetime.now(UTC) + timedelta(seconds=delay_seconds),
        )
    )
    await session.flush()


async def run() -> None:
    runtime = get_runtime_configuration(validate_profile_credentials=False)
    settings = runtime.settings
    configure_logging(service=f"{settings.service_name}-github-publisher", level=settings.log_level)
    logger = get_logger(__name__)
    engine = create_engine(settings, resolve_database_dsn(settings))
    try:
        await require_migration_head(engine)
        factory = create_session_factory(engine)
        owner = f"{socket.gethostname()}:{os.getpid()}:github-publisher"
        consumer = GitHubPublisherConsumer(factory, runtime, owner=owner)
        stop = asyncio.Event()
        loop = asyncio.get_running_loop()
        for signum in (signal.SIGTERM, signal.SIGINT):
            with suppress(NotImplementedError):
                loop.add_signal_handler(signum, stop.set)
        logger.info("github publisher ready", extra={"event": "github_publisher.ready"})
        while not stop.is_set():
            did_work = await consumer.process_one()
            if not did_work:
                with suppress(TimeoutError):
                    await asyncio.wait_for(
                        stop.wait(), timeout=settings.github_publisher.poll_interval_seconds
                    )
    finally:
        await engine.dispose()


def main() -> None:
    asyncio.run(run())


if __name__ == "__main__":
    main()
