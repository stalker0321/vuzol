"""A server operation from the lead's proposal to the host runner's result, on PostgreSQL."""

import asyncio
import json
import os
import subprocess
import sys
from datetime import timedelta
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
    _worker,
)
from tests.integration.leadership.test_task_control import command

from vuzol.leadership.model import LeadCommandDraft, LeadDecision
from vuzol.leadership.persistence import ManagedGoal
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
                "VUZOL_NODES_DIR": str(tmp_path / "nodes"),
                "VUZOL_NODE_OPS_DIR": str(tmp_path / "node-ops"),
            },
            check=True,
            timeout=60,
        )
        return [json.loads(path.read_text()) for path in queue.iterdir()]

    return run


_WAKEUPS = select(TransactionalOutbox).where(
    TransactionalOutbox.payload["wakeup_kind"].as_string() == "server_op_finished"
)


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
        # The result wakes the lead once, in the same transaction.
        async with factory() as session:
            (wakeup,) = await session.scalars(_WAKEUPS)
            assert (wakeup.destination, wakeup.operation_type) == ("project_lead", "lead_wakeup")
            assert wakeup.linked_entity_id == goal_id
            assert wakeup.payload == {
                "goal_id": str(goal_id),
                "wakeup_kind": "server_op_finished",
                "server_op_id": str(row.id),
                "op_id": "disk_status",
                "op_status": "succeeded",
            }


async def test_a_day_old_proposal_is_refused_until_the_lead_asks_again(
    postgres_dsn, runtime, run_host
):
    async with _factory(postgres_dsn) as factory:
        goal_id = await _enable(factory, await _session(factory))
        proposal = {"op_id": "disk_status", "params": {}, "reason": "Мало места"}
        await command(factory, goal_id, "propose_server_op", proposal)
        async with factory.begin() as session:
            old = await session.scalar(select(ServerOpRequest))
            old.created_at -= timedelta(hours=25)
        controls = TelegramControlService(runtime, factory)
        refused = await controls.accept(_press(old, "server_op_go", 1))
        assert (refused.status, refused.reason) == (IngressStatus.REJECTED, "server_op_expired")
        assert await asyncio.to_thread(run_host) == []

        await command(factory, goal_id, "propose_server_op", proposal)
        async with factory() as session:
            assert (await session.get(ServerOpRequest, old.id)).state == "cancelled"
            fresh = await session.scalar(
                select(ServerOpRequest).where(ServerOpRequest.state == "proposed")
            )
        queued = await controls.accept(_press(fresh, "server_op_go", 2))
        assert queued.reason == "server_op_queued"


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
    from vuzol.leadership.persistence import GoalDelegation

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


async def test_a_remote_operation_of_another_project_reaches_the_node_once(
    postgres_dsn, run_host, tmp_path
):
    from vuzol.leadership.server_ops import latest_node_ops
    from vuzol.ops.server_ops import ApprovedServerOp, enqueue_approved_op

    async with _factory(postgres_dsn) as factory:
        goal_id = await _enable(factory, await _session(factory))
        params = {"node": "vps-ua", "service": "wg-quick@wg0"}
        proposal = {"op_id": "remote_service_status", "params": params, "reason": "Проверка"}
        result = await command(factory, goal_id, "propose_server_op", proposal)
        assert result.status == "applied"
        async with factory.begin() as session:
            row = await session.scalar(select(ServerOpRequest))
            row.state, row.project_id = "approved", "ua-vpn"
        await asyncio.to_thread(
            enqueue_approved_op, ApprovedServerOp(id=row.id, op_id=row.op_id, params=row.params)
        )
        assert await asyncio.to_thread(run_host) == []
        async with factory() as session:
            done = await session.get(ServerOpRequest, row.id)
            # Claimed with both parameters; this host has no access to the node.
            assert done.state == "failed" and "не настроен" in done.output
            assert (await latest_node_ops(session, "ua-vpn"))["vps-ua"]["id"] == str(row.id)
            assert await latest_node_ops(session, "pharos") == {}

        # A host operation under another project is refused by the claim itself.
        async with factory.begin() as session:
            forged = await session.get(ServerOpRequest, row.id)
            forged.state, forged.op_id, forged.params = "approved", "disk_status", {}
        await asyncio.to_thread(
            enqueue_approved_op, ApprovedServerOp(id=row.id, op_id="disk_status", params={})
        )
        assert await asyncio.to_thread(run_host) == []
        async with factory() as session:
            assert (await session.get(ServerOpRequest, row.id)).state == "approved"


class _OpsLead:
    """Asks for the disk status first, then follows up on what the runner printed."""

    def __init__(self, *follow_up):
        self.follow_up = follow_up
        self.seen = []

    async def decide(self, snapshot):
        finished = snapshot.result_context.get("server_op_finished")
        if finished is None:
            draft = {"op_id": "disk_status", "params": {}, "reason": "Проверить диск"}
            return LeadDecision(commands=(LeadCommandDraft("propose_server_op", draft),))
        self.seen.append((finished, snapshot.result_context["server_ops"][0]))
        return LeadDecision(commands=self.follow_up, reply="Места мало, предлагаю очистку.")


async def _draft_goal(factory):
    goal_id = await _enable(factory, await _session(factory))
    async with factory.begin() as session:
        goal = await session.get(ManagedGoal, goal_id)
        goal.lifecycle = "draft"
    return goal_id


async def _lifecycle(factory, goal_id):
    async with factory() as session:
        return (await session.get(ManagedGoal, goal_id)).lifecycle


@pytest.mark.parametrize("lifecycle", ["draft", "waiting", "paused"])
async def test_finished_operation_wakes_the_lead_to_follow_up(
    postgres_dsn, runtime, run_host, lifecycle
):
    cleanup = {"op_id": "disk_cleanup", "params": {}, "reason": "Диск почти полон"}
    async with _factory(postgres_dsn) as factory:
        goal_id = await _draft_goal(factory)
        model = _OpsLead(LeadCommandDraft("propose_server_op", cleanup))
        worker = _worker(factory, model)
        assert await worker.process_one()
        # The request is not done while its operation is open.
        assert await _lifecycle(factory, goal_id) == "draft"
        async with factory.begin() as session:
            row = await session.scalar(select(ServerOpRequest))
            goal = await session.get(ManagedGoal, goal_id)
            goal.lifecycle = lifecycle
            goal.waiting_reason = "owner" if lifecycle == "waiting" else None
        pressed = await TelegramControlService(runtime, factory).accept(
            _press(row, "server_op_go", 1)
        )
        assert pressed.status is IngressStatus.HANDLED
        await asyncio.to_thread(run_host)

        for _ in range(5):
            if not await worker.process_one():
                break
        ((finished, shown),) = model.seen
        assert finished == {
            "server_op_id": str(row.id),
            "op_id": "disk_status",
            "op_status": "succeeded",
        }
        assert shown["id"] == str(row.id) and "df 'quoted' <output>" in shown["output"]
        async with factory() as session:
            goal = await session.get(ManagedGoal, goal_id)
            # Reading a result neither ends the owner's pause nor answers an open question.
            assert goal.lifecycle == lifecycle
            requests = list(
                await session.scalars(select(ServerOpRequest).order_by(ServerOpRequest.created_at))
            )
            assert [(item.op_id, item.state) for item in requests] == [
                ("disk_status", "succeeded"),
                ("disk_cleanup", "proposed"),
            ]
            replies = list(
                await session.scalars(
                    select(TransactionalOutbox.payload).where(
                        TransactionalOutbox.idempotency_key.like("lead:reply:%")
                    )
                )
            )
            (reply,) = [item for item in replies if "предлагаю очистку" in str(item)]
            assert (reply["chat_id"], reply["message_thread_id"]) == (CHAT, THREAD)


async def test_a_draft_closes_once_nothing_is_left_to_follow_up(postgres_dsn, runtime, run_host):
    async with _factory(postgres_dsn) as factory:
        goal_id = await _draft_goal(factory)
        worker = _worker(factory, _OpsLead())
        assert await worker.process_one()
        async with factory() as session:
            row = await session.scalar(select(ServerOpRequest))
        await TelegramControlService(runtime, factory).accept(_press(row, "server_op_go", 1))
        await asyncio.to_thread(run_host)
        for _ in range(5):
            if not await worker.process_one():
                break
        assert await _lifecycle(factory, goal_id) == "cancelled"


async def test_a_refused_operation_closes_its_draft_without_a_wakeup(postgres_dsn, runtime):
    async with _factory(postgres_dsn) as factory:
        goal_id = await _draft_goal(factory)
        assert await _worker(factory, _OpsLead()).process_one()
        async with factory() as session:
            row = await session.scalar(select(ServerOpRequest))
        await TelegramControlService(runtime, factory).accept(_press(row, "server_op_cancel", 1))
        assert await _lifecycle(factory, goal_id) == "cancelled"
        async with factory() as session:
            assert list(await session.scalars(_WAKEUPS)) == []


async def test_a_failed_operation_wakes_the_goal_that_is_live_now(postgres_dsn, run_host, tmp_path):
    from vuzol.ops.server_ops import ApprovedServerOp, enqueue_approved_op

    async with _factory(postgres_dsn) as factory:
        old = await _enable(factory, await _session(factory))
        proposal = {"op_id": "disk_status", "params": {}, "reason": "Проверка"}
        await command(factory, old, "propose_server_op", proposal)
        async with factory.begin() as session:
            row = await session.scalar(select(ServerOpRequest))
            row.state = "approved"
            (await session.get(ManagedGoal, old)).lifecycle = "completed"
        new = await _enable(factory, await _session(factory, THREAD + 1))
        (tmp_path / "stubs" / "df").write_text("#!/bin/sh\necho broken\nexit 3\n")
        await asyncio.to_thread(
            enqueue_approved_op, ApprovedServerOp(id=row.id, op_id=row.op_id, params=row.params)
        )
        await asyncio.to_thread(run_host)
        async with factory() as session:
            (wakeup,) = await session.scalars(_WAKEUPS)
            assert wakeup.linked_entity_id == new
            assert wakeup.payload["op_status"] == "failed"
            assert (await session.get(ServerOpRequest, row.id)).state == "failed"
