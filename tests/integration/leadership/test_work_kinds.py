"""Each kind of plan item is finished by its own proof, on PostgreSQL and a real repository.

Validation, review and applying are the real handlers; only the worker is scripted.
"""

import json
import uuid
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy import select
from tests.integration.leadership import test_managed_goal_flow as flow
from tests.integration.leadership.test_plan_revisions import approve_plan
from tests.integration.leadership.test_task_control import command

from vuzol.discussion.sequencer import WorkPackageSequenceConsumer
from vuzol.execution.data_outputs import build_receipt, snapshot_outputs
from vuzol.execution.git import LocalGit
from vuzol.execution.result_validation import ResultValidationHandler
from vuzol.execution.worktrees import WorktreeService
from vuzol.leadership.batches import propose_plan
from vuzol.leadership.continuation import continue_if_idle
from vuzol.leadership.evidence import (
    GOAL_HEAD_CHECKER,
    PENDING_CHECKER,
    _current_head,
    goal_outputs,
)
from vuzol.leadership.persistence import ManagedGoal, ManagedGoalEvidence
from vuzol.leadership.server_ops import after_owner_cancel
from vuzol.leadership.service import _goal_projection, plan_draft_from_payload
from vuzol.leadership.tasks import proof_underway, task_context
from vuzol.review.handler import ResultReviewHandler
from vuzol.storage.models import (
    Approval,
    DetachedRun,
    PlanRevisionItem,
    ServerOpRequest,
    Step,
    Task,
    TransactionalOutbox,
    WorkPackage,
    Worktree,
)
from vuzol.storage.types import StepStatus, TaskStatus
from vuzol.storage.unit_of_work import UnitOfWork
from vuzol.telegram.work_package_projections import build_work_package_plan_card
from vuzol.workflows.dispatch import WorkflowDispatcher
from vuzol.workflows.domain import StepOutcome

pytestmark = [pytest.mark.postgresql, pytest.mark.anyio]


@pytest.fixture
def anyio_backend():
    return "asyncio"


def _plan(*kinds):
    items = []
    for number, kind in enumerate(kinds, 1):
        (item,) = flow._plan("Work", f"Step {number}", ["it is done"], "/data/outputs")["items"]
        item["local_id"] = f"step-{number}"
        item["dependencies"] = [f"step-{number - 1}"] if number > 1 else []
        items.append(item if kind is None else {**item, "work_kind": kind})
    return {"plan": {"title": "Work", "items": items}}


class Bench:
    """One goal; ``work`` lists what the scripted worker does in its successive steps."""

    def __init__(self, factory, goal_id, repository, outputs):
        self.factory, self.goal_id = factory, goal_id
        self.repository, self.outputs = repository, outputs
        self.work = []
        self.payloads = []

    async def plan(self, *kinds):
        async with UnitOfWork(self.factory) as uow:
            goal = await uow.session.get(ManagedGoal, self.goal_id, with_for_update=True)
            draft = plan_draft_from_payload(_plan(*kinds))
            await propose_plan(uow, goal, draft, repository_path=self.repository)
        if len(kinds) > 1:
            assert (await approve_plan(self.factory, self.goal_id)).code == "applied"

    async def goal(self, session):
        return await session.get(ManagedGoal, self.goal_id)

    async def context(self):
        async with self.factory() as session:
            return await task_context(session, await self.goal(session))

    async def start(self):
        spec = (await self.context())["start_spec"]
        assert spec is not None
        result = await command(self.factory, self.goal_id, "start_task", {"spec": spec})
        assert result.status == "applied", result.reason
        await flow._drain(self.background)

    async def finish(self):
        """Start the next item, accept its result and apply it."""
        await self.start()
        await flow.accept_current_result(self.factory)
        await flow._drain(self.background)

    async def steps(self, step_type):
        async with self.factory() as session:
            rows = await session.scalars(
                select(Step).where(Step.step_type == step_type).order_by(Step.ordinal)
            )
            return list(rows)

    async def add_run(self, **changes):
        now = datetime.now(UTC)
        run_id = uuid.uuid4()
        fields = {
            "state": "completed",
            "done_count": 500,
            "total_count": 500,
            "error_count": 2,
            "started_at": now - timedelta(seconds=1),
            "finished_at": now,
            "outputs_collected_at": now,
            **changes,
        }
        async with self.factory.begin() as session:
            session.add(
                DetachedRun(
                    id=run_id,
                    project_id=flow.PROJECT,
                    goal_id=self.goal_id,
                    owner_user_id=flow.OWNER,
                    chat_id=flow.CHAT,
                    thread_id=flow.THREAD,
                    title="Обучение",
                    command=["python", "train.py"],
                    node="local",
                    container_name=f"run-{run_id}",
                    code_commit="c" * 40,
                    progress_path=".vuzol-progress.json",
                    stall_timeout_seconds=600,
                    max_duration_seconds=3600,
                    **fields,
                )
            )
        return run_id

    async def propose_op(self):
        payload = {"op_id": "disk_cleanup", "params": {}, "reason": "Мало места"}
        result = await command(self.factory, self.goal_id, "propose_server_op", payload)
        assert result.status == "applied", result.reason
        async with self.factory() as session:
            row = await session.scalar(
                select(ServerOpRequest).where(ServerOpRequest.state == "proposed")
            )
            return row.id

    async def end_op(self, op_id, state="succeeded"):
        async with self.factory.begin() as session:
            row = await session.get(ServerOpRequest, op_id)
            row.state, row.finished_at = state, datetime.now(UTC)
            row.output = "Total reclaimed space: 3GB"


@pytest.fixture
async def bench(postgres_dsn, tmp_path, monkeypatch):
    monkeypatch.delenv("VUZOL_TEST_DATABASE_DSN", raising=False)
    async with _bench(postgres_dsn, tmp_path) as value:
        yield value


@asynccontextmanager
async def _bench(dsn, tmp_path):
    repository = tmp_path / "repositories" / flow.PROJECT
    flow._git_init(repository)
    runtime = flow._runtime(tmp_path, repository, lead=True)
    root = runtime.settings.worktree_root
    outputs = tmp_path / "outputs"
    outputs.mkdir()
    git = LocalGit()
    worktrees = WorktreeService(root, git, retention_days=1)
    async with flow._factory(dsn) as factory:
        goal_id = await flow._enable(factory, await flow._session(factory))
        bench = Bench(factory, goal_id, repository, outputs)

        class Execute:
            async def execute(self, request, cancellation):
                del cancellation
                bench.payloads.append(request.payload)
                before = snapshot_outputs(outputs)
                async with factory.begin() as session:
                    row = await session.scalar(
                        select(Worktree).where(Worktree.run_id == request.run_id)
                    )
                    files = bench.work.pop(0) if bench.work else {}
                    for name, content in files.items():
                        target = root / row.path if name.startswith("repo:") else outputs
                        (target / name.removeprefix("repo:")).write_text(content)
                    await worktrees.retain(session, worktree_id=row.id)
                receipt = build_receipt(outputs, before, snapshot_outputs(outputs, before))
                return StepOutcome.succeeded({"text": "Done.", "outputs_receipt": receipt})

        workers = flow._workflow_workers(runtime, factory, git, worktrees)
        internal, heavy = workers[:2]
        internal._handlers["review"] = ResultReviewHandler(factory, git, worktree_root=root)
        heavy._handlers["execute_code"] = Execute()
        heavy._handlers["validate"] = ResultValidationHandler(
            factory, runtime.registries, git, worktree_root=root
        )
        bench.background = (
            WorkflowDispatcher(runtime, factory, owner="dispatch-test"),
            *workers,
            WorkPackageSequenceConsumer(runtime.settings, factory, owner="sequence", enabled=True),
        )
        yield bench


async def test_kind_is_stored_and_code_stays_the_default(bench):
    await bench.plan(None, "data", "experiment", "ops")
    async with bench.factory() as session:
        items = await session.scalars(select(PlanRevisionItem).order_by(PlanRevisionItem.ordinal))
        assert [item.work_kind for item in items] == ["code", "data", "experiment", "ops"]
        goal = await bench.goal(session)
        view = await _goal_projection(session, goal)
        card = (await build_work_package_plan_card(session, goal.current_package_id)).html
    assert [entry.get("work_kind") for entry in view["progress"]] == [
        None,
        "data",
        "experiment",
        "ops",
    ]
    # An approved plan is one line an item; ordinary code work is not labelled.
    lines = [line for line in card.splitlines() if line.startswith("▫️ ")]
    assert len(lines) == 4 and "Страница" not in card
    labels = ("📊 данные: ", "🧪 эксперимент: ", "🛠 операция на сервере: ")
    assert [sum(label in line for label in labels) for line in lines] == [0, 1, 1, 1]


async def test_data_without_a_recorded_file_is_sent_back_until_it_exists(bench):
    await bench.plan("data")
    # The first worker only talks; the repair, held to the same proof, delivers.
    bench.work = [{}, {"rows.csv": "id\n1\n2\n"}]
    await bench.start()

    (validation,) = await bench.steps("validate")
    first, repair = bench.payloads
    assert first["work_kind"] == repair["work_kind"] == "data"
    assert repair["repair_context"]["category"] == "validation_proof_missing"
    assert validation.status is StepStatus.COMPLETED
    proof = validation.result["work_proof"]
    assert [item["source"] for item in proof["observations"]] == ["outputs"]
    assert proof["observations"][0]["files"][0]["path"] == "rows.csv"
    (review,) = await bench.steps("review")
    assert review.result["structured_output"]["review_kind"] == "mechanical"
    async with bench.factory() as session:
        approval = await session.scalar(select(Approval))
    assert "Подтверждено системой" in approval.human_summary


async def test_data_is_never_done_on_words_or_a_dummy_commit(bench):
    await bench.plan("data")
    bench.work = [{"repo:README.md": f"# Dataset ready {n}\n"} for n in range(10)]
    await bench.start()
    (validation,) = await bench.steps("validate")
    assert validation.status is StepStatus.BLOCKED
    assert validation.failure_category == "validation_proof_missing"
    async with bench.factory() as session:
        assert (await session.scalar(select(Task))).status is not TaskStatus.WAITING_APPROVAL
        assert await session.scalar(select(Approval)) is None


async def test_experiment_script_change_is_committed_and_reviewed_with_its_proof(bench):
    await bench.plan("experiment")
    metrics = {"metrics.json": json.dumps({"f1": 0.8}), "config.json": "{}"}
    bench.work = [{**metrics, "repo:notes.md": "How it was measured\n"}]
    await bench.finish()
    (validation,) = await bench.steps("validate")
    assert validation.result["changed_files"] == ["notes.md"]
    assert validation.result["work_proof"]["work_kind"] == "experiment"
    async with bench.factory() as session:
        package = await session.scalar(select(WorkPackage))
        assert package.integration_head_commit == validation.result["result_commit"]


async def test_completed_run_proves_one_experiment_and_the_goal_sees_it(bench):
    stale = await bench.add_run()
    await bench.plan("experiment", "experiment")
    active = await bench.add_run(state="running", finished_at=None, outputs_collected_at=None)
    # While the run fills /data/outputs its item cannot start, and nobody is asked why.
    context = await bench.context()
    assert (context["start_spec"], context["start_blocked"]) == (
        None,
        {"reason": "detached_run_active"},
    )
    async with bench.factory.begin() as session:
        run = await session.get(DetachedRun, active)
        run.state = "completed"
        run.finished_at = run.outputs_collected_at = datetime.now(UTC)
    await bench.finish()

    (validation,) = await bench.steps("validate")
    observed = validation.result["work_proof"]["observations"]
    assert [item["id"] for item in observed] == [str(active)]
    assert str(stale) not in json.dumps(observed)
    async with bench.factory() as session:
        outputs = await goal_outputs(session, bench.goal_id)
        assert f"runtime/detached_runs/{active}" in {entry["evidence_path"] for entry in outputs}

    # The same run does not prove the second experiment.
    await bench.start()
    second = (await bench.steps("validate"))[-1]
    assert second.failure_category == "validation_proof_missing"


async def test_operation_item_needs_the_recorded_operation_and_no_worker(bench):
    await bench.plan("ops")
    assert (await bench.context())["start_blocked"] == {"reason": "ops_proof_missing"}
    failed = await bench.propose_op()
    async with bench.factory.begin() as session:
        goal = await bench.goal(session)
        assert await proof_underway(session, goal)
        # Waiting for the owner's button is not an idle lead.
        await continue_if_idle(session, goal, repeat_limit=2)
        assert "continuation" not in goal.constraints
    await bench.end_op(failed, "failed")
    assert (await bench.context())["start_blocked"] == {"reason": "ops_proof_missing"}

    done = await bench.propose_op()
    await bench.end_op(done)
    await bench.finish()
    assert bench.payloads == [] and await bench.steps("execute_code") == []
    (validation,) = await bench.steps("validate")
    observed = validation.result["work_proof"]["observations"]
    assert [(item["id"], item["state"]) for item in observed] == [
        (str(done), "succeeded"),
        (str(failed), "failed"),
    ]
    async with bench.factory() as session:
        goal = await bench.goal(session)
        package = await session.get(WorkPackage, goal.current_package_id)
        # No commit at all, yet a result the goal can be judged on.
        assert package.integration_head_commit == package.integration_base_commit
        assert await _current_head(session, goal) == package.integration_head_commit
        entries = await goal_outputs(session, goal.id)
        assert f"runtime/server_ops/{done}" in {entry["evidence_path"] for entry in entries}


async def test_start_is_refused_without_the_operation(bench):
    await bench.plan("data", "ops")
    bench.work = [{"rows.csv": "id\n1\n"}]
    await bench.finish()
    async with bench.factory() as session:
        goal = await bench.goal(session)
        from vuzol.leadership.tasks import start_spec

        package = await session.get(WorkPackage, goal.current_package_id)
        spec = await start_spec(session, goal, package)
    result = await command(bench.factory, bench.goal_id, "start_task", {"spec": spec})
    assert (result.status, result.reason) == ("denied", "ops_proof_missing")


async def test_cancelled_operation_gives_the_lead_a_turn(bench):
    await bench.plan("ops")
    op_id = await bench.propose_op()
    await bench.end_op(op_id, "cancelled")
    await after_owner_cancel(bench.factory, op_id)
    async with bench.factory() as session:
        key = f"lead:server-op-cancelled:{op_id}"
        row = await session.scalar(
            select(TransactionalOutbox).where(TransactionalOutbox.idempotency_key == key)
        )
        assert row.payload["wakeup_kind"] == "continuation"


async def test_run_that_ends_after_the_code_was_applied_reopens_the_verdict(bench):
    await bench.plan(None)
    bench.work = [{"repo:job.py": "print('job')\n"}]
    await bench.finish()
    async with bench.factory.begin() as session:
        rows = list(await session.scalars(select(ManagedGoalEvidence)))
        assert rows
        for row in rows:
            row.checker, row.satisfied = GOAL_HEAD_CHECKER, False
            row.observation = {**row.observation, "verdict": {"verdict": "insufficient"}}
    run_id = await bench.add_run()
    result = await command(bench.factory, bench.goal_id, "propose_completion", {})
    assert (result.status, result.reason) == ("applied", "verification_enqueued")
    async with bench.factory() as session:
        rows = list(await session.scalars(select(ManagedGoalEvidence)))
    assert all(row.checker == PENDING_CHECKER for row in rows)
    assert str(run_id) in json.dumps(rows[0].observation["outputs"])
    assert rows[0].observation["previous_verdict"] == {"verdict": "insufficient"}
