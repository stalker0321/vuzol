"""A deploy from the owner's button to the host runner's result, on PostgreSQL."""

import asyncio
import json
import os
import subprocess
import sys
import uuid

import psycopg
import pytest
from alembic import command
from alembic.config import Config
from sqlalchemy import select

from tests.integration.leadership.test_managed_goal_flow import (
    CHAT,
    OWNER,
    PROJECT,
    THREAD,
    _factory,
    _runtime,
)
from tests.integration.leadership.test_server_ops import _DATABASE, RUNNER
from vuzol.config import get_settings
from vuzol.storage.models import DeployRequestRow, TransactionalOutbox
from vuzol.telegram.controls import TelegramControlService
from vuzol.telegram.domain import ControlUpdate, IngressStatus

pytestmark = pytest.mark.postgresql

DEPLOY_RUNNER = RUNNER.with_name("vuzol-deploy-runner.sh")


@pytest.fixture
def anyio_backend():
    return "asyncio"


def _git(repo, *args):
    identity = ("-c", "user.name=t", "-c", "user.email=t@example.test")
    done = subprocess.run(
        ["git", "-C", str(repo), *identity, *args], check=True, capture_output=True, text=True
    )
    return done.stdout.strip()


@pytest.fixture
def repo(tmp_path):
    path = tmp_path / "repositories" / PROJECT
    script = path / "deploy/production/deploy.sh"
    script.parent.mkdir(parents=True)
    script.write_text(f'#!/bin/sh\necho "$1" >>{tmp_path}/deploys\n')
    script.chmod(0o755)
    _git(path, "init", "--quiet")
    _git(path, "add", ".")
    _git(path, "commit", "--quiet", "--no-gpg-sign", "-m", "release")
    return path


@pytest.fixture
def host(tmp_path, repo, postgres_dsn, monkeypatch):
    queue, stubs = tmp_path / "queue", tmp_path / "stubs"
    queue.mkdir()
    stubs.mkdir()
    monkeypatch.setenv("VUZOL_DEPLOY_QUEUE_DIR", str(queue))
    (stubs / "database.py").write_text(_DATABASE)
    docker = stubs / "docker"
    docker.write_text(f'#!/bin/sh\nexec {sys.executable} {stubs}/database.py "$@"\n')
    docker.chmod(0o755)

    def run():
        """Run once; return the commits deployed so far."""
        subprocess.run(
            ["sh", str(DEPLOY_RUNNER)],
            env={
                "PATH": f"{stubs}:{os.environ['PATH']}",
                "DSN": postgres_dsn.replace("postgresql+psycopg://", "postgresql://", 1),
                "VUZOL_SOURCE_REPO": str(repo),
                "VUZOL_MANAGED_REPO": str(repo),
                "VUZOL_DEPLOY_QUEUE_DIR": str(queue),
                "VUZOL_DEPLOY_LOCK": str(tmp_path / "lock"),
                "VUZOL_INSTALLED_FILE": str(tmp_path / "installed"),
                "VUZOL_EXECUTOR_RUNTIME_DIR": str(tmp_path / "runtime"),
                "VUZOL_DEPLOY_SETTLE_SECONDS": "0",
            },
            check=False,
            timeout=60,
        )
        done = tmp_path / "deploys"
        return done.read_text().split() if done.exists() else []

    run.pending = queue / "pending.json"
    return run


def _press(action, update_id, sha=None):
    return ControlUpdate(
        bot_id="main",
        update_id=update_id,
        callback_query_id=f"cb-{update_id}",
        chat_id=CHAT,
        user_id=OWNER,
        message_thread_id=THREAD,
        message_id=77,
        action_kind=action,
        deploy_sha=sha,
    )


async def _states(factory):
    async with factory() as session:
        rows = await session.scalars(select(DeployRequestRow).order_by(DeployRequestRow.created_at))
        return [row.state for row in rows]


@pytest.mark.anyio
async def test_the_button_approves_one_deploy(postgres_dsn, tmp_path, repo, host):
    sha = _git(repo, "rev-parse", "HEAD")
    runtime = _runtime(tmp_path, repo, lead=True, discussion=False)
    async with _factory(postgres_dsn) as factory:
        controls = TelegramControlService(runtime, factory)
        # Pressed twice, then cancelled: nothing is left to run.
        for update_id in (1, 2):
            result = await controls.accept(_press("deploy_go", update_id, sha[:12]))
            assert result.status is IngressStatus.HANDLED
        assert await _states(factory) == ["cancelled", "approved"]
        replay = host.pending.read_text()
        await controls.accept(_press("deploy_cancel", 3))
        assert await _states(factory) == ["cancelled", "cancelled"]
        assert await asyncio.to_thread(host) == []

        # The old file put back does not bring the approval back.
        host.pending.write_text(replay)
        assert await asyncio.to_thread(host) == []
        assert not host.pending.exists()

        await controls.accept(_press("deploy_go", 4, sha[:12]))
        approved = json.loads(host.pending.read_text())
        # An approval covers its own commit only.
        host.pending.write_text(json.dumps({**approved, "commit_sha": "0" * 40}))
        assert await asyncio.to_thread(host) == []
        assert await _states(factory) == ["cancelled", "cancelled", "approved"]

        host.pending.write_text(json.dumps(approved))
        assert await asyncio.to_thread(host) == [sha]
        assert not host.pending.exists()
        host.pending.write_text(json.dumps(approved))
        assert await asyncio.to_thread(host) == [sha]
        async with factory() as session:
            row = await session.get(DeployRequestRow, uuid.UUID(approved["id"]))
            assert (row.state, row.commit_sha) == ("succeeded", sha)
            assert row.finished_at is not None
            notice = await session.scalar(
                select(TransactionalOutbox).where(
                    TransactionalOutbox.idempotency_key == f"telegram:deploy:{row.id}:result"
                )
            )
            assert notice.payload["chat_id"] == CHAT
            assert notice.payload["message_thread_id"] == THREAD
            assert notice.payload["html"].startswith("✅")


@pytest.mark.anyio
async def test_an_interrupted_deploy_is_closed_as_failed(postgres_dsn, tmp_path, repo, host):
    sha = _git(repo, "rev-parse", "HEAD")
    runtime = _runtime(tmp_path, repo, lead=True, discussion=False)
    async with _factory(postgres_dsn) as factory:
        await TelegramControlService(runtime, factory).accept(_press("deploy_go", 1, sha[:12]))
        async with factory.begin() as session:
            (await session.scalar(select(DeployRequestRow))).state = "running"
        assert await asyncio.to_thread(host) == []
        assert await _states(factory) == ["failed"]
        assert not host.pending.exists()


def test_deploy_requests_migration_round_trip(postgres_dsn, monkeypatch):
    monkeypatch.setenv("VUZOL_DATABASE_DSN_REFERENCE", "env:VUZOL_DATABASE_DSN")
    monkeypatch.setenv("VUZOL_DATABASE_DSN", postgres_dsn)
    get_settings.cache_clear()
    config = Config("alembic.ini")
    insert = (
        "INSERT INTO deploy_requests (id, commit_sha, requested_by_user_id, chat_id, thread_id, "
        "state) VALUES (gen_random_uuid(), %s, 1, 1, 1, %s)"
    )
    try:
        command.downgrade(config, "b5d7f9a1c3e6")  # pragma: allowlist secret
        with psycopg.connect(postgres_dsn.replace("+psycopg", "", 1)) as connection:
            assert connection.execute("SELECT to_regclass('deploy_requests')").fetchone() == (None,)
        command.upgrade(config, "c6e8a0b2d4f7")  # pragma: allowlist secret
        with psycopg.connect(postgres_dsn.replace("+psycopg", "", 1)) as connection:
            connection.execute(insert, ("a" * 40, "approved"))
            for values in (("main", "approved"), ("A" * 40, "approved"), ("a" * 40, "proposed")):
                with pytest.raises(psycopg.errors.CheckViolation), connection.transaction():
                    connection.execute(insert, values)
    finally:
        command.upgrade(config, "head")
        get_settings.cache_clear()
