"""Tests for project-lead file delivery (Telegram direct send & 24h download link)."""

from __future__ import annotations

import asyncio
import hashlib
import io
import os
import subprocess
import uuid
import zipfile
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from vuzol.discussion.domain import DomainError
from vuzol.execution.artifacts import ArtifactStore
from vuzol.leadership.actor import Actor
from vuzol.leadership.commands import LeadCommandName
from vuzol.leadership.file_delivery import deliver_project_file
from vuzol.leadership.persistence import POLICY_REVISION
from vuzol.leadership.policy import authorize
from vuzol.leadership.provider_model import parse_lead_response
from vuzol.storage.models import TransactionalOutbox
from vuzol.storage.unit_of_work import UnitOfWork
from vuzol.telegram.delivery import (
    DeliveryAction,
    PermanentDeliveryError,
    _prepare_lead_file_delivery,
)


class _FakeOutbox:
    def __init__(self) -> None:
        self.items: list[dict[str, object]] = []

    async def enqueue(self, **kwargs: object) -> None:
        self.items.append(dict(kwargs))


class _FakeSession:
    def __init__(self) -> None:
        self.added: list[object] = []

    async def scalar(self, *_args: object, **_kwargs: object) -> None:
        return None

    def add(self, obj: object) -> None:
        self.added.append(obj)

    flush = AsyncMock()


def _fake_uow() -> tuple[UnitOfWork, _FakeOutbox, _FakeSession]:
    uow = UnitOfWork.__new__(UnitOfWork)
    outbox = _FakeOutbox()
    session = _FakeSession()
    uow.outbox = outbox  # type: ignore[assignment]
    uow.session = session  # type: ignore[assignment]
    return uow, outbox, session


def _goal(*, integration_branch: str = "vuzol-managed/demo/1") -> SimpleNamespace:
    return SimpleNamespace(
        id=uuid.UUID("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"),
        project_id="demo-proj",
        integration_branch=integration_branch,
        source_chat_id=-10012345,
        source_thread_id=42,
    )


def _init_repo_detached_main(repo_dir) -> None:
    env = {
        **os.environ,
        "GIT_AUTHOR_NAME": "Test",
        "GIT_AUTHOR_EMAIL": "test@example.com",
        "GIT_COMMITTER_NAME": "Test",
        "GIT_COMMITTER_EMAIL": "test@example.com",
    }
    subprocess.run(["git", "init", "-b", "main", str(repo_dir)], check=True, env=env)
    (repo_dir / "README.md").write_text("initial\n", encoding="utf-8")
    subprocess.run(["git", "-C", str(repo_dir), "add", "."], check=True, env=env)
    subprocess.run(["git", "-C", str(repo_dir), "commit", "-m", "init"], check=True, env=env)
    # Detach HEAD at init commit, then advance main with extension files (matches live kp repo).
    init_sha = subprocess.check_output(
        ["git", "-C", str(repo_dir), "rev-parse", "HEAD"], text=True
    ).strip()
    ext_dir = repo_dir / "ext"
    ext_dir.mkdir()
    (ext_dir / "manifest.json").write_text('{"manifest_version": 3}', encoding="utf-8")
    (ext_dir / "content.js").write_text("console.log('hi');", encoding="utf-8")
    subprocess.run(["git", "-C", str(repo_dir), "add", "."], check=True, env=env)
    subprocess.run(["git", "-C", str(repo_dir), "commit", "-m", "add ext"], check=True, env=env)
    subprocess.run(
        ["git", "-C", str(repo_dir), "checkout", "--detach", init_sha], check=True, env=env
    )


def test_deliver_file_policy_and_contract() -> None:
    decision = parse_lead_response(
        {
            "reply": "Отправляю архив.",
            "commands": [
                {
                    "name": "deliver_file",
                    "payload": {
                        "source": "repo",
                        "path": "ext",
                        "filename": "extension.zip",
                        "caption": "Готово",
                    },
                    "reason": "deliver built extension",
                }
            ],
        }
    )
    assert decision.commands[0].name == "deliver_file"
    auth = authorize(
        Actor.agent("agent:project-lead:demo-proj", "worker"),
        LeadCommandName.DELIVER_FILE,
        feature_enabled=True,
        project_id="demo-proj",
        goal_project_id="demo-proj",
        goal_owner_user_id=720205109,
        delegation_project_id="demo-proj",
        delegation_agent_principal_id="agent:project-lead:demo-proj",
        delegation_actions=frozenset(),
        delegation_revoked=False,
        delegation_expired=False,
        delegation_policy_revision=POLICY_REVISION,
    )
    assert auth.allowed is True


def test_deliver_repo_directory_zip_to_telegram_on_detached_head(tmp_path) -> None:
    repo = tmp_path / "repo"
    artifacts_root = tmp_path / "artifacts"
    downloads_root = tmp_path / "downloads"
    _init_repo_detached_main(repo)

    uow, outbox, _ = _fake_uow()
    result = asyncio.run(
        deliver_project_file(
            uow,
            _goal(),  # type: ignore[arg-type]
            {
                "source": "repo",
                "path": "ext",
                "filename": "../evil/ext",
                "caption": "Расширение <ok>",
            },
            repository=repo,
            data_root=tmp_path / "data",
            artifact_root=artifacts_root,
            downloads_root=downloads_root,
        )
    )

    assert result["mode"] == "telegram"
    assert result["filename"] == "ext.zip"
    assert len(outbox.items) == 1
    payload = outbox.items[0]["payload"]
    assert isinstance(payload, dict)
    assert payload["role"] == "lead_file_delivery"
    assert payload["chat_id"] == -10012345
    assert payload["message_thread_id"] == 42

    store = ArtifactStore(artifacts_root, max_bytes=1024, retention_days=1)
    outbox_row = TransactionalOutbox(
        destination="telegram",
        operation_type="send_message",
        linked_entity_type="managed_goal",
        linked_entity_id=uuid.uuid4(),
        idempotency_key="k1",
        payload=payload,
    )
    prepared = _prepare_lead_file_delivery(outbox_row, store)
    assert prepared.action == DeliveryAction.SEND_DOCUMENT
    assert prepared.document_filename == "ext.zip"
    assert prepared.html == "Расширение &lt;ok&gt;"
    with zipfile.ZipFile(io.BytesIO(prepared.document_content)) as zf:
        files = [name for name in zf.namelist() if not name.endswith("/")]
        assert sorted(files) == ["ext/content.js", "ext/manifest.json"]


def test_deliver_outputs_large_file_creates_24h_link(tmp_path) -> None:
    data_root = tmp_path / "data"
    outputs = data_root / "demo-proj" / "outputs"
    outputs.mkdir(parents=True)
    apk = outputs / "app release.apk"
    apk.write_bytes(b"A" * 2048)

    uow, outbox, session = _fake_uow()
    result = asyncio.run(
        deliver_project_file(
            uow,
            _goal(),  # type: ignore[arg-type]
            {"source": "outputs", "path": "app release.apk", "caption": "Сборка"},
            repository=None,
            data_root=data_root,
            artifact_root=tmp_path / "artifacts",
            downloads_root=tmp_path / "downloads",
            downloads_base_url="https://hryshyn.dev/download",
            telegram_file_max_bytes=1024,
            download_file_max_bytes=10_000,
        )
    )

    assert result["mode"] == "download_link"
    assert result["url"].startswith("https://hryshyn.dev/download/")
    assert result["url"].endswith("/app%20release.apk")
    assert outbox.items == []
    assert len(session.added) == 1
    notice = session.added[0]
    assert isinstance(notice, TransactionalOutbox)
    assert "Ссылка действует 24 часа." in notice.payload["html"]
    assert "https://hryshyn.dev/download/" in notice.payload["html"]


def test_deliver_file_rejects_unsafe_paths_and_tampered_hashes(tmp_path) -> None:
    data_root = tmp_path / "data"
    outputs = data_root / "demo-proj" / "outputs"
    outputs.mkdir(parents=True)
    outside = tmp_path / "secret.txt"
    outside.write_text("secret", encoding="utf-8")
    (outputs / "link.txt").symlink_to(outside)

    uow, _, _ = _fake_uow()
    for bad in (
        {"source": "outputs", "path": "../secret.txt"},
        {"source": "repo", "path": ".git/config"},
        {"source": "outputs", "path": "link.txt"},
    ):
        with pytest.raises(DomainError) as exc_info:
            asyncio.run(
                deliver_project_file(
                    uow,
                    _goal(),  # type: ignore[arg-type]
                    bad,
                    repository=tmp_path / "missing",
                    data_root=data_root,
                    artifact_root=tmp_path / "artifacts",
                    downloads_root=tmp_path / "downloads",
                )
            )
        assert exc_info.value.code == "deliver_file_path_invalid"

    artifacts_root = tmp_path / "artifacts"
    delivery_dir = artifacts_root / "deliveries" / "abc"
    delivery_dir.mkdir(parents=True)
    f = delivery_dir / "file.bin"
    f.write_bytes(b"real-bytes")
    store = ArtifactStore(artifacts_root, max_bytes=100, retention_days=1)
    bad_item = TransactionalOutbox(
        destination="telegram",
        operation_type="send_message",
        linked_entity_type="managed_goal",
        linked_entity_id=uuid.uuid4(),
        idempotency_key="k2",
        payload={
            "role": "lead_file_delivery",
            "chat_id": -10012345,
            "message_thread_id": 42,
            "delivery_rel_path": "deliveries/abc/file.bin",
            "sha256": hashlib.sha256(b"other").hexdigest(),
            "size_bytes": 10,
            "filename": "file.bin",
        },
    )
    with pytest.raises(PermanentDeliveryError, match="lead_file_delivery_hash_mismatch"):
        _prepare_lead_file_delivery(bad_item, store)
