"""A server operation from the lead's proposal to the host runner's result, on PostgreSQL."""

import asyncio
import json
import os
import subprocess
import sys
from pathlib import Path

import pytest
from sqlalchemy import func, select
from tests.integration.leadership.test_managed_goal_flow import (
    CHAT,
    OWNER,
    PROJECT,
    THREAD,
    _enable,
    _factory,
    _runtime,
    _session,
)
from tests.integration.leadership.test_task_control import command

from vuzol.leadership.server_ops import recent_server_ops
from vuzol.storage.models import ServerOpRequest, TransactionalOutbox
from vuzol.telegram.controls import TelegramControlService
from vuzol.telegram.domain import ControlUpdate, IngressStatus

pytestmark = [pytest.mark.postgresql, pytest.mark.anyio]

RUNNER = Path(__file__).resolve().parents[3] / "deploy/production/vuzol-ops-runner.sh"
# Stands in for "docker exec ... psql": quotes the variables the way psql does.
_DATABASE = r"""
import os, re, sys
import psycopg
from psycopg import sql
args = sys.argv[1:]
if args[0] != "exec":
    print("docker output")
    sys.exit()
values = dict(args[i + 1].split("=", 1) for i, arg in enumerate(args) if arg == "-v")
with psycopg.connect(os.environ["DSN"]) as connection:
    query = re.sub(
        r":'(\w+)'",
        lambda match: sql.Literal(values[match.group(1)]).as_string(connection),
        sys.stdin.read(),
    )
    cursor = connection.execute(query)
    for row in cursor.fetchall() if cursor.description else ():
        print(*row, sep="|")
"""


@pytest.fixture
def anyio_backend():
    return "asyncio"


@pytest.fixture
def runtime(tmp_path):
    repo = tmp_path / "repositories" / PROJECT
    repo.mkdir(parents=True)
    return _runtime(tmp_path, repo, lead=True, discussion=False)


@pytest.fixture
def run_host(tmp_path, postgres_dsn, monkeypatch):
    queue, stubs = tmp_path / "ops", tmp_path / "stubs"
    queue.mkdir()
    stubs.mkdir()
    monkeypatch.setenv("VUZOL_OPS_QUEUE_DIR", str(queue))
    (stubs / "database.py").write_text(_DATABASE)
    (stubs / "docker").write_text(f'#!/bin/sh\nexec {sys.executable} {stubs}/database.py "$@"\n')
    for name in ("df", "du", "journalctl"):
        (stubs / name).write_text(f"#!/bin/sh\necho \"{name} 'quoted' <output>\"\n")
    for path in stubs.iterdir():
        path.chmod(0o755)

    def run():
        subprocess.run(
            ["sh", str(RUNNER)],
            env={
                "PATH": f"{stubs}:{os.environ['PATH']}",
                "DSN": postgres_dsn.replace("postgresql+psycopg://", "postgresql://", 1),
                "VUZOL_OPS_QUEUE_DIR": str(queue),
                "VUZOL_DEPLOY_LOCK": str(tmp_path / "lock"),
                "VUZOL_OPS_SETTLE_SECONDS": "0",
            },
            check=True,
            timeout=60,
        )
        return [json.loads(path.read_text()) for path in queue.iterdir()]

    return run


def _press(row, action, update_id):
    return ControlUpdate(
        bot_id="main",
        update_id=update_id,
        callback_query_id=f"cb-{update_id}",
        chat_id=CHAT,
        user_id=OWNER,
        message_thread_id=THREAD,
        message_id=77,
        action_kind=action,
        server_op_id=row.id,
    )


async def _payloads(factory, row):
    async with factory() as session:
        items = await session.scalars(
            select(TransactionalOutbox).where(
                TransactionalOutbox.idempotency_key.like(f"telegram:server_op:{row.id}:%")
            )
        )
        return {item.idempotency_key.rsplit(":", 1)[1]: item.payload for item in items}


async def test_proposal_confirmation_and_result(postgres_dsn, runtime, run_host):
    async with _factory(postgres_dsn) as factory:
        goal_id = await _enable(factory, await _session(factory))
        proposal = {"op_id": "disk_status", "params": {}, "reason": "Мало места"}
        result = await command(factory, goal_id, "propose_server_op", proposal)
        assert (result.status, result.result["state"]) == ("applied", "proposed")
        async with factory() as session:
            row = await session.scalar(select(ServerOpRequest))
        assert (row.chat_id, row.thread_id, row.owner_user_id) == (CHAT, THREAD, OWNER)

        # Two quick presses: one decides, the other changes nothing.
        controls = TelegramControlService(runtime, factory)
        presses = await asyncio.gather(
            controls.accept(_press(row, "server_op_go", 1)),
            controls.accept(_press(row, "server_op_go", 2)),
        )
        assert {item.status for item in presses} == {IngressStatus.HANDLED, IngressStatus.DUPLICATE}

        assert await asyncio.to_thread(run_host) == []
        assert await asyncio.to_thread(run_host) == []
        async with factory() as session:
            done = await session.get(ServerOpRequest, row.id)
            assert (done.state, done.card_message_id) == ("succeeded", 77)
            assert done.finished_at is not None and "df 'quoted' <output>" in done.output
            (seen,) = await recent_server_ops(session, PROJECT)
            assert (seen["op_id"], seen["state"]) == ("disk_status", "succeeded")
        payloads = await _payloads(factory, row)
        assert set(payloads) == {"proposal", "decision", "finished", "result"}
        assert payloads["finished"]["message_id"] == 77
        assert payloads["finished"]["callback_buttons"] == []
        assert payloads["finished"]["html"].startswith("✅ <b>Проверка диска</b>")
        assert "df &#x27;quoted&#x27; &lt;output&gt;" in payloads["result"]["html"]
        assert payloads["result"]["message_thread_id"] == THREAD


async def test_file_without_a_committed_approval_never_runs(postgres_dsn, runtime, run_host):
    from vuzol.ops.server_ops import ApprovedServerOp, enqueue_approved_op

    async with _factory(postgres_dsn) as factory:
        goal_id = await _enable(factory, await _session(factory))
        proposal = {"op_id": "restart_tunnel", "params": {"node": "gcp"}, "reason": "Упал"}
        await command(factory, goal_id, "propose_server_op", proposal)
        async with factory() as session:
            row = await session.scalar(select(ServerOpRequest))
        same = ApprovedServerOp(id=row.id, op_id=row.op_id, params=row.params)
        await asyncio.to_thread(enqueue_approved_op, same)
        assert len(await asyncio.to_thread(run_host)) == 1

        # Approved for one node, but the file names another: refused.
        async with factory.begin() as session:
            (await session.get(ServerOpRequest, row.id)).state = "approved"
        other = same.model_copy(update={"params": {"node": "vps-ua"}})
        await asyncio.to_thread(enqueue_approved_op, other)
        assert await asyncio.to_thread(run_host) == []
        async with factory() as session:
            assert (await session.get(ServerOpRequest, row.id)).state == "approved"


async def test_other_projects_and_unlisted_operations_store_nothing(postgres_dsn):
    from vuzol.leadership.persistence import GoalDelegation, ManagedGoal

    async with _factory(postgres_dsn) as factory:
        goal_id = await _enable(factory, await _session(factory))
        good = {"op_id": "disk_status", "params": {}, "reason": "Проверка"}
        denied = await command(factory, goal_id, "propose_server_op", {**good, "op_id": "sh"})
        assert (denied.status, denied.reason) == ("denied", "server_op_unknown")
        async with factory.begin() as session:
            goal = await session.get(ManagedGoal, goal_id)
            goal.project_id = "other"
            (await session.get(GoalDelegation, goal.delegation_id)).project_id = "other"
        from vuzol.leadership.commands import LeadCommand
        from vuzol.leadership.service import LeadershipCommandService
        from vuzol.workflows.application import Principal

        denied = await LeadershipCommandService(factory, enabled=True).apply_human(
            Principal(OWNER, "telegram"),
            LeadCommand(
                name="propose_server_op",
                project_id="other",
                goal_id=goal_id,
                expected_version=1,
                idempotency_key="other-project",
                payload=good,
            ),
        )
        assert (denied.status, denied.reason) == ("denied", "system_project_only")
        async with factory() as session:
            assert await session.scalar(select(func.count()).select_from(ServerOpRequest)) == 0
