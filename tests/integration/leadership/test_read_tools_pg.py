"""Real claims, receipts and ledger; scripted provider I/O only."""

import json
import logging
import uuid
from datetime import UTC, datetime
from decimal import Decimal

import pytest
from jsonschema import Draft202012Validator
from sqlalchemy import func, select, text
from tests.integration.leadership.test_lead_review_regressions import control
from tests.integration.leadership.test_lead_surface import _profile, _settings, _Transport
from tests.integration.leadership.test_managed_goal_flow import (
    PROJECT,
    _enable,
    _factory,
    _session,
)
from tests.integration.leadership.test_model_assignment_receipts import _claim, _worker
from tests.integration.leadership.test_stage2_contracts import expire_claim

from vuzol.config.registries import ProfileRegistry
from vuzol.leadership.commands import LeadCommandName
from vuzol.leadership.persistence import (
    GoalDelegation,
    LeadershipCommandReceipt,
    LeadershipInference,
    LeadershipTurn,
    ManagedGoal,
)
from vuzol.leadership.read_tools import SystemDiagnosticsArgs, _system_diagnostics
from vuzol.leadership.service import read_projection
from vuzol.providers.domain import NormalizedUsage
from vuzol.storage.models import (
    Event,
    ProviderBudgetReservation,
    Run,
    Step,
    SupervisedProcess,
    Task,
    UsageRecord,
    WorkPackage,
    Worktree,
)
from vuzol.storage.types import IdempotencyClass, ProcessStatus

pytestmark = [pytest.mark.postgresql, pytest.mark.anyio]


@pytest.fixture
def anyio_backend():
    return "asyncio"


def read(name="read_status", **args):
    return {"name": name, "args": args}


class Scripted(_Transport):
    def __init__(self, *answers):
        super().__init__({})
        self.answers = list(answers)

    async def execute(self, request, profile, cancellation):
        self.payload = self.answers.pop(0)
        Draft202012Validator(request.output_json_schema).validate(self.payload)
        result = await super().execute(request, profile, cancellation)
        return result.model_copy(
            update={
                "usage": NormalizedUsage(
                    input_tokens=12, output_tokens=4, duration_ms=1, cost_units=Decimal(".1")
                )
            }
        )


def worker(factory, settings, adapter, owner="reads"):
    profiles = ProfileRegistry((_profile().model_copy(update={"context_limit": 100000}),))
    return _worker(factory, settings, adapter, owner=owner, profiles=profiles)


def audits(request):
    return [audit for item in request.context for audit in json.loads(item.content)["tool_results"]]


async def test_direct_decision_is_round_zero(postgres_dsn, monkeypatch):
    settings = _settings(monkeypatch, "lead-local")
    adapter = Scripted({"reply": "", "commands": []})
    async with _factory(postgres_dsn) as factory:
        await _enable(factory, await _session(factory))
        assert await worker(factory, settings, adapter).process_one()
        async with factory() as session:
            row = (await session.scalars(select(LeadershipInference))).one()
            assert row.round == 0 and row.state == "received"
            assert row.id == adapter.requests[0].task_id
            assert await session.scalar(select(func.count()).select_from(UsageRecord)) == 1


async def test_reads_share_projections_and_have_separate_receipts(postgres_dsn, monkeypatch):
    settings = _settings(monkeypatch, "lead-local")
    adapter = Scripted(
        {"tool_calls": [read(), read("read_result"), read("recall", query="unmatched")]},
        {"reply": "", "commands": []},
    )
    async with _factory(postgres_dsn) as factory:
        goal_id = await _enable(factory, await _session(factory))
        lead = worker(factory, settings, adapter)
        claim = await _claim(factory, lead, "reads")
        async with factory() as session:
            goal = await session.get(ManagedGoal, goal_id)
            grant = await session.get(GoalDelegation, goal.delegation_id)
            before = goal.version
            expected = [
                await read_projection(session, name, goal, grant)
                for name in (LeadCommandName.GET_PROJECT_STATE, LeadCommandName.GET_RESULT)
            ]
        decision = await lead._infer(claim)
        assert decision.usage == {"cost_known": True, "cost_amount": 0.2}
        assert [a["result"] for a in audits(adapter.requests[1])[:2]] == expected
        assert audits(adapter.requests[1])[2]["result"] == {"hits": [], "message": "no matches"}
        async with factory() as session:
            rows = list(
                await session.scalars(
                    select(LeadershipInference).order_by(LeadershipInference.round)
                )
            )
            assert [r.round for r in rows] == [0, 1]
            assert all(r.state == "received" for r in rows)
            assert len(rows[0].tool_audit) == 3
            assert rows[0].tool_audit[2]["name"] == "recall"
            assert rows[0].tool_audit[2]["hit_count"] == 0
            assert rows[0].tool_audit[2]["result_bytes"] > 0
            assert rows[1].tool_audit == []
            assert rows[1].request["context"][0]["source"] == "untrusted_lead_tool_result"
            assert rows[0].reservation_id != rows[1].reservation_id
            assert await session.scalar(select(func.count()).select_from(UsageRecord)) == 2
            assert (
                await session.scalar(select(func.count()).select_from(ProviderBudgetReservation))
                == 2
            )
            assert (await session.get(ManagedGoal, goal_id)).version == before
            assert not await session.scalar(
                select(LeadershipCommandReceipt).where(
                    LeadershipCommandReceipt.actor_kind == "agent"
                )
            )
        # Saving the decision exposes aggregate usage on the turn itself.
        assert await lead._save_decision(goal_id, claim.wakeup_id, decision, claim=claim)
        async with factory() as session:
            turn = await session.scalar(select(LeadershipTurn))
            assert turn.usage == {"cost_known": True, "cost_amount": 0.2}


async def test_repeated_read_is_suppressed_audited_and_measured(postgres_dsn, monkeypatch, caplog):
    caplog.set_level(logging.INFO, logger="vuzol.leadership.turn_efficiency")
    settings = _settings(monkeypatch, "lead-local")
    adapter = Scripted(
        {"tool_calls": [read()]},
        {"tool_calls": [read(), read("recall", query="unmatched")]},
        {"reply": "", "commands": []},
    )
    async with _factory(postgres_dsn) as factory:
        goal_id = await _enable(factory, await _session(factory))
        lead = worker(factory, settings, adapter)
        await lead._infer(await _claim(factory, lead, "reads"))
        status, again, recall = audits(adapter.requests[2])
        assert status["result"]["goal_id"] == str(goal_id)
        assert again["result"] == {
            "hint": "already read earlier in this turn — use the result above"
        }
        assert recall["result"]["hits"] == []
        async with factory() as session:
            rows = list(
                await session.scalars(
                    select(LeadershipInference).order_by(LeadershipInference.round)
                )
            )
    assert [a.get("duplicate", False) for r in rows for a in r.tool_audit] == [False, True, False]
    (event,) = [r for r in caplog.records if getattr(r, "event", "") == "lead.turn_efficiency"]
    assert event.turn_id == str(rows[0].turn_id) and event.goal_id == str(goal_id)
    assert (event.rounds, event.tool_calls_executed, event.duplicate_calls_suppressed) == (3, 2, 1)
    assert (event.input_tokens, event.output_tokens, event.resumed) == (36, 12, False)


async def test_recall_finds_what_the_owner_saved_in_the_inbox(postgres_dsn, monkeypatch):
    """Owner 2026-10-31: a tool forwarded to the private inbox is found by project leads."""
    from vuzol.storage.models import InboxItem

    settings = _settings(monkeypatch, "lead-local")
    adapter = Scripted(
        {"tool_calls": [read("recall", query="агентские инструменты")]},
        {"reply": "", "commands": []},
    )
    async with _factory(postgres_dsn) as factory:
        goal_id = await _enable(factory, await _session(factory))
        async with factory.begin() as session:
            goal = await session.get(ManagedGoal, goal_id)
            for owner, title in ((goal.owner_user_id, "agent-kit"), (goal.owner_user_id + 1, "x")):
                session.add(
                    InboxItem(
                        owner_user_id=owner,
                        chat_id=owner,
                        ordinal=0,
                        kind="repo",
                        title=title,
                        summary="Агентские инструменты для лида",
                        tags=["агенты"],
                        fields={"verdict": "Годный, MIT"},
                        evidence="",
                        answers=[],
                    )
                )
        lead = worker(factory, settings, adapter)
        claim = await _claim(factory, lead, "reads")
        await lead._infer(claim)
        hits = audits(adapter.requests[1])[0]["result"]["hits"]
        assert [hit["kind"] for hit in hits] == ["owner_inbox_repo"]
        assert hits[0]["text"].startswith("agent-kit") and "Годный, MIT" in hits[0]["text"]


@pytest.mark.parametrize("state", ["received", "sending", "unknown"])
async def test_restart_preserves_followup_request_without_rereading_or_resending(
    postgres_dsn, monkeypatch, state
):
    settings = _settings(monkeypatch, "lead-local")
    adapter = Scripted({"tool_calls": [read()]}, {"reply": "", "commands": []})
    async with _factory(postgres_dsn) as factory:
        await _enable(factory, await _session(factory))
        first = worker(factory, settings, adapter, "before")
        await first._infer(await _claim(factory, first, "before"))
        async with factory.begin() as session:
            row = await session.scalar(
                select(LeadershipInference).where(LeadershipInference.round == 1)
            )
            saved = row.request
            if state != "received":
                row.state, row.result = state, None
        await expire_claim(factory)

        async def cannot_read(*args, **kwargs):
            raise AssertionError("Replay must use the saved request, not reread mutable data")

        monkeypatch.setattr("vuzol.leadership.read_tools.execute_read", cannot_read)
        second = worker(factory, settings, adapter, "after")
        assert await second.process_one()
        assert len(adapter.requests) == 2
        async with factory() as session:
            row = await session.scalar(
                select(LeadershipInference).where(LeadershipInference.round == 1)
            )
            assert row.request == saved
            goal = await session.scalar(select(ManagedGoal))
            assert goal.waiting_reason == (
                "model_idle" if state == "received" else "lead_inference_reconciliation"
            )
            assert await session.scalar(select(func.count()).select_from(UsageRecord)) == 2


@pytest.mark.parametrize("boundary", ["before_read", "after_read"])
async def test_revoked_authority_stops_tools_or_reinvoke_without_commands(
    postgres_dsn, monkeypatch, boundary
):
    from vuzol.leadership import read_tools

    settings = _settings(monkeypatch, "lead-local")
    adapter = Scripted(
        {"tool_calls": [read()]},
        {"reply": "", "commands": [{"name": "pause_goal", "payload": {}, "reason": ""}]},
    )
    async with _factory(postgres_dsn) as factory:
        goal_id = await _enable(factory, await _session(factory))
        original = read_tools.execute_read

        async def revoke(factory, snapshot, call, **kwargs):
            if boundary == "before_read":
                assert (await control(factory, goal_id, "revoke_delegation")).status == "applied"
            result = await original(factory, snapshot, call, **kwargs)
            assert (await control(factory, goal_id, "revoke_delegation")).status == "applied"
            return result

        monkeypatch.setattr(read_tools, "execute_read", revoke)
        await worker(factory, settings, adapter).process_one()
        assert len(adapter.requests) == 1
        async with factory() as session:
            inference = await session.scalar(select(LeadershipInference))
            assert len(inference.tool_audit) == 1
            entry = inference.tool_audit[0]
            assert entry["name"] == "read_status"
            if boundary == "before_read":
                assert entry["error"] == "read_authority_unavailable"
                assert entry["result_bytes"] == 0
            else:
                assert entry["result_bytes"] > 0
            assert not await session.scalar(
                select(LeadershipCommandReceipt).where(
                    LeadershipCommandReceipt.actor_kind == "agent"
                )
            )


async def test_tool_session_is_postgresql_read_only(postgres_dsn, monkeypatch):
    settings = _settings(monkeypatch, "lead-local")
    adapter = Scripted({"tool_calls": [read()]}, {"reply": "", "commands": []})
    original = read_projection

    async def observe(session, *args):
        assert await session.scalar(text("SHOW transaction_read_only")) == "on"
        return await original(session, *args)

    monkeypatch.setattr("vuzol.leadership.service.read_projection", observe)
    async with _factory(postgres_dsn) as factory:
        await _enable(factory, await _session(factory))
        lead = worker(factory, settings, adapter)
        assert (await lead._infer(await _claim(factory, lead, "reads"))).commands == ()


async def _seed_other_project(session, goal):
    """One row of each diagnosed kind for a second project, beside the live goal."""
    other = ManagedGoal(
        project_id="other",
        owner_user_id=goal.owner_user_id,
        discussion_session_id=goal.discussion_session_id,
        delegation_id=goal.delegation_id,
        original_request="other",
        scope_text="other",
        integration_branch="vuzol-managed/other",
        lifecycle="completed",
    )
    task = Task(
        user_id=goal.owner_user_id,
        project_id="other",
        original_text="other task",
        task_type="code",
    )
    package = WorkPackage(
        session_id=goal.discussion_session_id, project_id="other", title="other package"
    )
    session.add_all([other, task, package])
    await session.flush()
    run = Run(
        task_id=task.id,
        workflow_type="code",
        workflow_version="1",
        budget_mode="normal",
        configuration_revision="c",
        policy_revision="p",
    )
    turn = LeadershipTurn(
        goal_id=other.id,
        wakeup_id=uuid.uuid4(),
        lease_epoch=1,
        goal_version=1,
        scope_revision=1,
        fence_epoch=1,
        status="applied",
        owner="test",
        decision={"reply": "done", "commands": []},
    )
    session.add_all([run, turn])
    await session.flush()
    step = Step(
        run_id=run.id,
        ordinal=1,
        step_type="code",
        idempotency_class=IdempotencyClass.READ_ONLY,
        timeout_seconds=60,
    )
    worktree = Worktree(
        task_id=task.id,
        run_id=run.id,
        project_id="other",
        repository_identity_hash="a" * 64,
        base_commit="b" * 40,
        default_branch="main",
        expected_target_head="b" * 40,
        branch="vuzol/other",
        path="/work/diagnostics-other",
        owner="test",
        retention_until=datetime.now(UTC),
    )
    session.add_all([step, worktree])
    await session.flush()
    common = {
        "lease_generation": 1,
        "provider_attempt": 1,
        "command_envelope_hash": "c" * 64,
        "command_envelope": {},
        "sandbox_spec_hash": "d" * 64,
        "container_runtime": "docker",
        "image_digest": "sha256:e",
        "working_directory": "/work",
        "status": ProcessStatus.RUNNING,
    }
    session.add_all(
        [
            SupervisedProcess(
                profile_id="task-bound",
                idempotency_key="1" * 64,
                task_id=task.id,
                run_id=run.id,
                step_id=step.id,
                worktree_id=worktree.id,
                **common,
            ),
            SupervisedProcess(
                profile_id="turn-bound",
                idempotency_key="2" * 64,
                leadership_turn_id=turn.id,
                invocation_id=uuid.uuid4(),
                **common,
            ),
        ]
    )
    entities = {
        "managed_goal": other.id,
        "work_package": package.id,
        "task": task.id,
        "run": run.id,
    }
    session.add_all(
        Event(
            entity_type=kind,
            entity_id=entity_id,
            event_type=f"other.{kind}",
            actor_type="system",
            payload={"api_key": "do-not-show"},  # pragma: allowlist secret
        )
        for kind, entity_id in entities.items()
    )


async def test_system_diagnostics_sections_filter_by_project(postgres_dsn, monkeypatch):
    settings = _settings(monkeypatch, "lead-local")
    adapter = Scripted({"reply": "", "commands": []})
    async with _factory(postgres_dsn) as factory:
        goal_id = await _enable(factory, await _session(factory))
        assert await worker(factory, settings, adapter).process_one()
        async with factory.begin() as session:
            await _seed_other_project(session, await session.get(ManagedGoal, goal_id))

        async def diagnose(section, project_id=None):
            async with factory.begin() as session:
                await session.execute(text("SET TRANSACTION READ ONLY"))
                args = SystemDiagnosticsArgs(section=section, project_id=project_id, limit=30)
                return (await _system_diagnostics(session, args))[section]

        for section in ("goals", "tasks", "turns", "steps", "processes"):
            rows = await diagnose(section, "other")
            assert rows and {row["project_id"] for row in rows} == {"other"}, section
        assert {row["profile_id"] for row in await diagnose("processes", "other")} == {
            "task-bound",
            "turn-bound",
        }
        events = await diagnose("events", "other")
        assert {row["event_type"] for row in events} == {
            "other.managed_goal",
            "other.work_package",
            "other.task",
            "other.run",
        }
        assert "do-not-show" not in json.dumps(events)
        own = await diagnose("events", PROJECT)
        assert not [row for row in own if row["event_type"].startswith("other.")]
        assert [row["project_id"] for row in await diagnose("inferences")] == [PROJECT]
        assert len(await diagnose("inferences", PROJECT)) == 1
        assert await diagnose("inferences", "other") == []


async def test_native_reads_are_audited_while_the_send_is_open(postgres_dsn, monkeypatch):
    """One claude call, one receipt: its MCP reads land on the row still being sent."""
    pytest.importorskip("mcp")
    import shutil
    import sys
    import tempfile
    from pathlib import Path

    from mcp import ClientSession, StdioServerParameters
    from mcp.client.stdio import stdio_client

    from vuzol.config.models import LaunchMode
    from vuzol.leadership.mcp_read_server import current_lead_reads

    states = []

    class NativeCli(Scripted):
        async def execute(self, request, profile, cancellation):
            session = current_lead_reads.get()
            session.launched = True
            relay = StdioServerParameters(
                command=sys.executable, args=["-I", "-S", str(session.directory / "relay.py")]
            )
            async with stdio_client(relay) as streams, ClientSession(*streams) as mcp:
                await mcp.initialize()
                await mcp.list_tools()
                self.status = await mcp.call_tool("read_status", {})
                self.escape = await mcp.call_tool("read_file", {"path": "../secret"})
            async with factory() as db:
                states.append((await db.scalars(select(LeadershipInference))).one().state)
            return await super().execute(request, profile, cancellation)

    root = Path(tempfile.mkdtemp(prefix="vz"))
    settings = _settings(monkeypatch, "lead-local")
    settings = settings.model_copy(
        update={
            "worktree_root": root,
            "project_lead": settings.project_lead.model_copy(update={"native_read_tools": True}),
        }
    )
    profile = _profile().model_copy(
        update={
            "provider": "claude",
            "launch_mode": LaunchMode.CLI,
            "context_limit": 100000,
            "sandbox_required": True,
            "runtime_identity": "claude",
            "state_directory": root,
        }
    )
    adapter = NativeCli({"reply": "", "commands": []})
    try:
        async with _factory(postgres_dsn) as factory:
            await _enable(factory, await _session(factory))
            lead = _worker(
                factory, settings, adapter, owner="reads", profiles=ProfileRegistry((profile,))
            )
            await lead._infer(await _claim(factory, lead, "reads"))
            assert states == ["sending"]
            assert not adapter.status.isError
            assert json.loads(adapter.escape.content[0].text) == {"error": "unsafe_path"}
            async with factory() as session:
                row = (await session.scalars(select(LeadershipInference))).one()
                assert row.state == "received"
                assert [(a["call"], a["name"]) for a in row.tool_audit] == [
                    (0, "read_status"),
                    (1, "read_file"),
                ]
                assert await session.scalar(select(func.count()).select_from(UsageRecord)) == 1
    finally:
        shutil.rmtree(root, ignore_errors=True)
