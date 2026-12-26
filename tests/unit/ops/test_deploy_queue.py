"""Queued self-deploy: queue file, executor drain gate and Telegram /deploy."""

import asyncio
import os
import signal
import subprocess
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock
from uuid import UUID, uuid4

import pytest

from vuzol.cli import executor
from vuzol.config.models import TopicConfig, TopicKind
from vuzol.ops.deploy_queue import (
    DeployRequest,
    clear_pending_deploy,
    deploy_queue_dir,
    deploy_queued_since,
    enqueue_deploy,
    is_deploy_draining,
    read_pending_deploy,
)
from vuzol.telegram.adapter import control_update, dispatch_update
from vuzol.telegram.controls import TelegramControlService
from vuzol.telegram.deploy import CANCELLED_TEXT, QUEUED_TEXT, resolve_commit
from vuzol.telegram.domain import ControlUpdate, IngressResult, IngressStatus, MessageUpdate
from vuzol.telegram.ingress import TelegramIngressService
from vuzol.telegram.layout import is_deploy_command


def _request(sha: str = "a" * 40) -> DeployRequest:
    return DeployRequest(
        id=UUID(int=1),
        commit_sha=sha,
        requested_by_user_id=42,
        requested_at="2026-12-22T10:00:00+00:00",
    )


@pytest.fixture
def queue(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    directory = tmp_path / "queue"
    monkeypatch.setenv("VUZOL_DEPLOY_QUEUE_DIR", str(directory))
    return directory


def test_queue_round_trip(tmp_path: Path) -> None:
    directory = tmp_path / "nested" / "queue"
    assert not is_deploy_draining(directory)
    assert read_pending_deploy(directory) is None
    path = enqueue_deploy(_request(), directory)
    assert path == directory / "pending.json"
    assert path.stat().st_mode & 0o777 == 0o644
    assert list(directory.iterdir()) == [path]
    assert is_deploy_draining(directory)
    assert read_pending_deploy(directory) == _request()
    assert clear_pending_deploy(directory)
    assert not clear_pending_deploy(directory)
    assert not is_deploy_draining(directory)


def test_queue_directory_override(queue: Path, tmp_path: Path) -> None:
    assert deploy_queue_dir() == queue
    assert deploy_queue_dir(tmp_path) == tmp_path


def test_malformed_request_still_drains_but_reads_as_none(tmp_path: Path) -> None:
    (tmp_path / "pending.json").write_text("{not json")
    assert is_deploy_draining(tmp_path)
    assert read_pending_deploy(tmp_path) is None


@pytest.mark.parametrize(
    "sha", ["", "main", "a" * 39, "a" * 41, "A" * 40, "g" * 40, "a" * 40 + "\n", "-" + "a" * 39]
)
def test_request_accepts_only_a_full_lowercase_sha(sha: str) -> None:
    with pytest.raises(ValueError, match="invalid commit sha"):
        _request(sha)


def test_queue_age_is_read_from_the_file(tmp_path: Path) -> None:
    assert deploy_queued_since(tmp_path) is None
    path = enqueue_deploy(_request(), tmp_path)
    os.utime(path, (1_000_000, 1_000_000))
    assert deploy_queued_since(tmp_path) == datetime.fromtimestamp(1_000_000, UTC)


def test_is_deploy_command() -> None:
    assert is_deploy_command("/deploy")
    assert is_deploy_command("/deploy@vuzol_bot")
    assert not is_deploy_command("/deploy now")
    assert not is_deploy_command(None)


@pytest.mark.anyio
@pytest.mark.parametrize("draining", [False, True])
async def test_executor_pauses_only_coding_lanes_while_draining(
    queue: Path, monkeypatch: pytest.MonkeyPatch, draining: bool
) -> None:
    if draining:
        enqueue_deploy(_request())
    callbacks: dict[int, Any] = {}
    loop = SimpleNamespace(
        add_signal_handler=lambda signum, callback: callbacks.update({signum: callback})
    )
    monkeypatch.setattr(asyncio, "get_running_loop", lambda: loop)
    lanes = [MagicMock(spec=["process_one"]) for _ in range(4)]
    for lane in lanes:
        lane.process_one = AsyncMock(return_value=False)
    worktrees, providers, lead, node = lanes

    async def lead_turn() -> bool:
        if lead.process_one.await_count == 3:
            callbacks[signal.SIGTERM]()
        return False

    lead.process_one.side_effect = lead_turn
    chain = executor.ExecutorChain(worktrees, providers, lead=lead, node_providers=(node,))
    await executor._run_loop(chain, 0.001)

    assert worktrees.process_one.await_count > 0
    assert (providers.process_one.await_count == 0) is draining
    assert (node.process_one.await_count == 0) is draining


class _Uow:
    def __init__(self) -> None:
        self.inbox = MagicMock()
        self.inbox.receive_once = AsyncMock(return_value=(uuid4(), True))
        self.inbox.mark_processed = AsyncMock()
        self.outbox = MagicMock()
        self.outbox.enqueue = AsyncMock()
        self.session = MagicMock()
        self.session.execute = AsyncMock()

    async def __aenter__(self) -> "_Uow":
        return self

    async def __aexit__(self, *_args: object) -> None:
        return None

    def card(self) -> dict[str, Any]:
        payload: dict[str, Any] = self.outbox.enqueue.await_args_list[0].kwargs["payload"]
        return payload

    def buttons(self) -> list[str]:
        return [data for row in self.card()["callback_buttons"] for _label, data in row]


@pytest.fixture
def uow(monkeypatch: pytest.MonkeyPatch) -> _Uow:
    fake = _Uow()
    monkeypatch.setattr("vuzol.telegram.deploy.UnitOfWork", lambda _factory: fake)
    return fake


@pytest.fixture
def repository(tmp_path: Path) -> tuple[Path, str]:
    path = tmp_path / "repo"
    git = ["git", "-C", str(path), "-c", "user.name=t", "-c", "user.email=t@example.test"]
    subprocess.run(["git", "init", "--quiet", str(path)], check=True)
    subprocess.run(
        [*git, "commit", "--quiet", "--no-gpg-sign", "--allow-empty", "-m", "fix <b>"], check=True
    )
    head = subprocess.run([*git, "rev-parse", "HEAD"], check=True, capture_output=True, text=True)
    return path, head.stdout.strip()


def _topic(kind: TopicKind, project_id: str | None = None) -> TopicConfig:
    return TopicConfig(
        chat_id=-100,
        message_thread_id=5,
        kind=kind,
        project_id=project_id,
        default_workflow="simple_model_task",
    )


def _runtime(topic: TopicConfig, path: Path) -> MagicMock:
    runtime = MagicMock()
    runtime.settings.allowed_chat_ids = {-100}
    runtime.settings.allowed_user_ids = {42}
    runtime.registries.topics.resolve.return_value = topic
    runtime.registries.projects.get.return_value.repository_path = path
    return runtime


def _message() -> MessageUpdate:
    return MessageUpdate(
        bot_id="main",
        update_id=12,
        chat_id=-100,
        message_thread_id=5,
        message_id=31,
        user_id=42,
        text="/deploy",
    )


def _press(action: str, sha: str | None = None, user_id: int = 42) -> ControlUpdate:
    return ControlUpdate(
        bot_id="main",
        update_id=13,
        callback_query_id="cb",
        chat_id=-100,
        user_id=user_id,
        message_thread_id=5,
        message_id=77,
        action_kind=action,
        deploy_sha=sha,
    )


@pytest.mark.anyio
async def test_resolve_commit(repository: tuple[Path, str]) -> None:
    path, sha = repository
    assert await resolve_commit(path, "HEAD") == (sha, "fix <b>")
    assert await resolve_commit(path, "0" * 12) is None


@pytest.mark.anyio
@pytest.mark.parametrize("queued", [False, True])
async def test_deploy_command_shows_target_or_queue(
    queue: Path,
    repository: tuple[Path, str],
    uow: _Uow,
    monkeypatch: pytest.MonkeyPatch,
    queued: bool,
) -> None:
    path, sha = repository
    if queued:
        enqueue_deploy(_request(sha))
    monkeypatch.setattr("vuzol.telegram.ingress.validate_message", lambda *a, **k: None)
    runtime = _runtime(_topic(TopicKind.PROJECT, "vuzol"), path)
    result = await TelegramIngressService(runtime, MagicMock()).accept_message(_message())

    assert result.status is IngressStatus.HANDLED
    assert sha[:12] in uow.card()["html"]
    if queued:
        assert uow.buttons() == ["v3:dp:cancel"]
    else:
        assert "fix &lt;b&gt;" in uow.card()["html"]
        assert uow.buttons() == [f"v3:dp:go:{sha[:12]}", "v3:dp:cancel"]


@pytest.mark.anyio
async def test_deploy_command_is_refused_in_other_projects(
    uow: _Uow, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr("vuzol.telegram.ingress.validate_message", lambda *a, **k: None)
    runtime = _runtime(_topic(TopicKind.PROJECT, "other"), tmp_path)
    result = await TelegramIngressService(runtime, MagicMock()).accept_message(_message())

    assert result.status is IngressStatus.REJECTED
    uow.outbox.enqueue.assert_not_awaited()


def test_deploy_callbacks_are_parsed() -> None:
    def parse(data: str) -> object:
        query = SimpleNamespace(
            id="cb",
            data=data,
            message=SimpleNamespace(
                chat=SimpleNamespace(id=-100), message_thread_id=5, message_id=77
            ),
        )
        update = SimpleNamespace(
            update_id=1, callback_query=query, effective_user=SimpleNamespace(id=42)
        )
        return control_update(update, "main")  # type: ignore[arg-type]

    go = parse("v3:dp:go:0123456789ab")
    assert isinstance(go, ControlUpdate)
    assert (go.action_kind, go.deploy_sha, go.message_id) == ("deploy_go", "0123456789ab", 77)
    cancel = parse("v3:dp:cancel")
    assert isinstance(cancel, ControlUpdate) and cancel.action_kind == "deploy_cancel"
    for data in ("v3:dp:go", "v3:dp:go:main", "v3:dp:go:0123456789abcd", "v3:dp:cancel:x"):
        assert parse(data) is None


@pytest.mark.anyio
async def test_v3_callback_reaches_the_control_handler() -> None:
    query = MagicMock()
    query.data = "v3:dp:cancel"
    query.id = "cb"
    query.message.chat.id = -100
    query.message.message_thread_id = 5
    query.message.message_id = 77
    query.answer = AsyncMock()
    update = MagicMock(update_id=1, callback_query=query)
    update.effective_user.id = 42
    on_control = AsyncMock(
        return_value=IngressResult(status=IngressStatus.HANDLED, reason="deploy_cancelled")
    )
    on_message = AsyncMock()

    await dispatch_update(update, bot_id="main", on_message=on_message, on_control=on_control)

    on_control.assert_awaited_once()
    on_message.assert_not_awaited()
    query.answer.assert_awaited_once_with(text=CANCELLED_TEXT, show_alert=False)


@pytest.mark.anyio
async def test_go_queues_the_full_sha_and_cancel_clears_it(
    queue: Path, repository: tuple[Path, str], uow: _Uow
) -> None:
    path, sha = repository
    service = TelegramControlService(_runtime(_topic(TopicKind.SYSTEM), path), MagicMock())

    result = await service.accept(_press("deploy_go", sha[:12]))
    assert (result.status, result.reason) == (IngressStatus.HANDLED, "deploy_queued")
    pending = read_pending_deploy()
    assert pending is not None
    assert (pending.commit_sha, pending.chat_id, pending.thread_id) == (sha, -100, 5)
    row = uow.session.add.call_args.args[0]
    assert (row.id, row.commit_sha, row.requested_by_user_id) == (pending.id, sha, 42)
    assert (uow.card()["html"], uow.card()["message_id"]) == (QUEUED_TEXT, 77)

    uow.outbox.enqueue.reset_mock()
    result = await service.accept(_press("deploy_cancel"))
    assert result.reason == "deploy_cancelled"
    assert not is_deploy_draining()
    assert (uow.card()["html"], uow.buttons()) == (CANCELLED_TEXT, [])


@pytest.mark.anyio
@pytest.mark.parametrize("case", ["unknown_sha", "stranger", "other_project"])
async def test_go_is_refused(
    queue: Path, repository: tuple[Path, str], uow: _Uow, case: str
) -> None:
    path, sha = repository
    topic = _topic(TopicKind.PROJECT, "other" if case == "other_project" else "vuzol")
    service = TelegramControlService(_runtime(topic, path), MagicMock())
    press = _press(
        "deploy_go",
        "0" * 12 if case == "unknown_sha" else sha[:12],
        user_id=7 if case == "stranger" else 42,
    )

    result = await service.accept(press)

    assert result.status is IngressStatus.REJECTED
    assert not is_deploy_draining()
    uow.outbox.enqueue.assert_not_awaited()
