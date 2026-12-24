"""A goal whose whole result is data in /data/outputs finishes without a repository change."""

import json
import sqlite3

import pytest
from sqlalchemy import select
from tests.integration.leadership import test_managed_goal_flow as flow
from tests.integration.leadership.test_plan_revisions import approve_plan

from vuzol.config.models import ProviderRole
from vuzol.config.settings import get_settings
from vuzol.discussion.sequencer import WorkPackageSequenceConsumer
from vuzol.execution.data_outputs import build_receipt, snapshot_outputs
from vuzol.execution.git import LocalGit
from vuzol.execution.result_validation import ResultValidationHandler
from vuzol.execution.worktrees import WorktreeService
from vuzol.leadership.evidence import (
    GOAL_HEAD_CHECKER,
    PENDING_CHECKER,
    _current_head,
    record_head_evidence,
)
from vuzol.leadership.persistence import ManagedGoal, ManagedGoalEvidence
from vuzol.providers.domain import (
    EffectiveProfileState,
    NormalizedUsage,
    ProviderResult,
    ProviderResultStatus,
)
from vuzol.storage.models import Approval, Step, WorkPackage, Worktree
from vuzol.telegram.domain import MessageUpdate
from vuzol.telegram.ingress import TelegramIngressService
from vuzol.workflows.dispatch import WorkflowDispatcher
from vuzol.workflows.domain import StepOutcome

pytestmark = [pytest.mark.postgresql, pytest.mark.anyio]


@pytest.fixture
def anyio_backend():
    return "asyncio"


class _Transport:
    """Lead, planner and goal reviewer; the reviewer passes only on the recorded rows."""

    def __init__(self):
        self.reviews = []

    async def execute(self, request, profile, cancellation):
        del profile, cancellation
        prompt = request.original_input
        if request.role is ProviderRole.PLANNER:
            plan = flow._plan("Dataset", "Build the dataset", ["seven cases"], "/data/outputs")
            payload = {"plan": plan}
        elif request.role is ProviderRole.REVIEWER:
            body = json.loads(prompt.split("\n", 1)[1])
            self.reviews.append(body)
            (entry,) = body.get("runtime_outputs") or [None]
            files = entry["files"] if entry else []
            passed = any(item.get("sqlite_rows") == {"cases": 7} for item in files)
            payload = {
                "result_commit": body["result_commit"],
                "criteria": [
                    {
                        "criterion_id": item["id"],
                        "verdict": "pass" if passed else "insufficient",
                        "explanation": "The database holds seven cases." if passed else "No data.",
                        "evidence_paths": [entry["evidence_path"]] if passed else [],
                    }
                    for item in body["criteria"]
                ],
            }
        elif "package: completed" in prompt:
            payload = {"commands": [{"name": "propose_completion", "payload": {}}]}
        elif "package: draft" in prompt or "package: approved" in prompt:
            context = json.loads(prompt.split("result_context: ", 1)[1])
            spec = context["task_control"]["start_spec"]
            payload = {"commands": [{"name": "start_task", "payload": {"spec": spec}}]}
        else:
            request_plan = {"goal": "Build the dataset", "constraints": []}
            payload = {"commands": [{"name": "request_plan", "payload": request_plan}]}
        if request.role is ProviderRole.LEAD:
            payload["reply"] = "Готовлю следующий шаг."
        return ProviderResult(
            status=ProviderResultStatus.SUCCEEDED,
            structured_output=payload,
            usage=NormalizedUsage(duration_ms=1),
            adapter_version="fixture-provider",
        )

    async def health(self, profile):
        del profile
        return EffectiveProfileState()


async def test_data_only_goal_completes_on_its_outputs(postgres_dsn, tmp_path, monkeypatch):
    monkeypatch.delenv("VUZOL_TEST_DATABASE_DSN", raising=False)
    monkeypatch.setenv("VUZOL_PROJECT_LEAD__ENABLED", "true")
    get_settings.cache_clear()
    repository = tmp_path / "repositories" / flow.PROJECT
    base = flow._git_init(repository)
    runtime = flow._runtime(tmp_path, repository, lead=True)
    settings = runtime.settings
    outputs = tmp_path / "outputs"
    outputs.mkdir()
    git = LocalGit()
    worktrees = WorktreeService(settings.worktree_root, git, retention_days=1)
    transport = _Transport()
    try:
        async with flow._factory(postgres_dsn) as factory:

            class Execute:
                async def execute(self, request, cancellation):
                    del cancellation
                    before = snapshot_outputs(outputs)
                    connection = sqlite3.connect(outputs / "cases.sqlite")
                    connection.execute("CREATE TABLE cases (id INTEGER)")
                    connection.executemany("INSERT INTO cases VALUES (?)", [(n,) for n in range(7)])
                    connection.commit()
                    connection.close()
                    async with factory.begin() as session:
                        row = await session.scalar(
                            select(Worktree).where(Worktree.run_id == request.run_id)
                        )
                        await worktrees.retain(session, worktree_id=row.id)
                    after = snapshot_outputs(outputs, before)
                    return StepOutcome.succeeded(
                        {
                            "text": "Built the dataset.",
                            "outputs_receipt": build_receipt(outputs, before, after),
                        }
                    )

            class Review:
                async def execute(self, request, cancellation):
                    del cancellation
                    async with factory() as session:
                        row = await session.scalar(
                            select(Worktree).where(Worktree.run_id == request.run_id)
                        )
                    verdict = {
                        "schema_version": "review.fixture",
                        "verdict": "pass",
                        "review_kind": "fixture",
                        "risk": "low",
                        "base_commit": row.base_commit,
                        "result_commit": row.result_commit,
                        "diff_hash": row.diff_hash,
                        "findings": [],
                    }
                    return StepOutcome.succeeded({"structured_output": verdict})

            workers = flow._workflow_workers(runtime, factory, git, worktrees)
            internal, heavy = workers[:2]
            internal._handlers["review"] = Review()
            heavy._handlers["execute_code"] = Execute()
            validator = ResultValidationHandler(
                factory, runtime.registries, git, worktree_root=settings.worktree_root
            )
            heavy._handlers["validate"] = validator
            background = (
                WorkflowDispatcher(runtime, factory, owner="dispatch-test"),
                *workers,
                WorkPackageSequenceConsumer(settings, factory, owner="sequence", enabled=True),
            )
            await TelegramIngressService(runtime, factory).accept_message(
                MessageUpdate(
                    bot_id="bot",
                    update_id=11,
                    chat_id=flow.CHAT,
                    message_thread_id=flow.THREAD,
                    message_id=11,
                    user_id=flow.OWNER,
                    text="/lead collect seven cases into a database",
                )
            )
            lead = flow._provider_worker(factory, settings, owner="lead", transport=transport)
            assert await lead.process_one()
            async with factory() as session:
                goal_id = (await session.scalar(select(ManagedGoal))).id
            assert (await approve_plan(factory, goal_id)).code == "applied"
            assert await lead.process_one()
            assert await lead.process_one()
            await flow._drain(background)
            async with factory() as session:
                steps = {
                    step.step_type: (step.status.value, step.failure_summary)
                    for step in await session.scalars(select(Step))
                }
                approval = await session.scalar(select(Approval))
                assert approval is not None, steps
                assert "/data/outputs: новых файлов 1" in approval.human_summary
            await flow.accept_current_result(factory)
            await flow._drain(background)
            for _ in range(15):
                if not await lead.process_one():
                    break

            async with factory.begin() as session:
                goal = await session.get(ManagedGoal, goal_id)
                assert goal.lifecycle == "completed", goal.waiting_reason
                package = await session.get(WorkPackage, goal.current_package_id)
                assert package.integration_head_commit == base
                assert len(transport.reviews) == 1

                # More data on the same commit is new evidence: the old verdict is void.
                rows = list(await session.scalars(select(ManagedGoalEvidence)))
                assert rows and all(row.checker == GOAL_HEAD_CHECKER for row in rows)
                worktree = await session.scalar(select(Worktree))
                snapshot = {
                    "package": package,
                    "worktree_path": worktree.path,
                    "repository_path": str(repository),
                    "result_commit": base,
                }
                await record_head_evidence(session, **snapshot)
                assert all(row.checker == GOAL_HEAD_CHECKER for row in rows)
                step = await session.scalar(select(Step).where(Step.step_type == "execute_code"))
                receipt = json.loads(json.dumps(step.result["outputs_receipt"]))
                receipt["files"][0]["sqlite_rows"] = {"cases": 9}
                step.result = {**step.result, "outputs_receipt": receipt}
                await session.flush()
                await record_head_evidence(session, **snapshot)
                assert all((r.checker, r.satisfied) == (PENDING_CHECKER, False) for r in rows)
                assert rows[0].observation["previous_verdict"]["verdict"] == "pass"

                # Without delivered data an unchanged branch is still no result at all.
                assert await _current_head(session, goal) == base
                step.result = {**step.result, "outputs_receipt": {**receipt, "changed": False}}
                await session.flush()
                assert await _current_head(session, goal) is None
    finally:
        get_settings.cache_clear()
