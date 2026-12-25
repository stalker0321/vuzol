"""External billed jobs from the lead's proposal to their files, on PostgreSQL."""

import asyncio
import json
import uuid
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy import select, text, update
from sqlalchemy.exc import IntegrityError
from tests.fakes.huggingface import CONTROL_TOKEN, JOB_ID, JOB_TOKEN, FakeHub, published
from tests.integration.leadership.test_managed_goal_flow import (
    OWNER,
    PROJECT,
    TEST_REPOSITORY_ROOT,
    _enable,
    _factory,
    _runtime,
    _session,
)
from tests.unit.execution.test_compute_runs import ENVIRONMENT, compute_settings
from tests.unit.leadership.test_compute_job_proposals import REQUEST

from vuzol.execution.compute_runs import ComputeRuns, RoutedRuns
from vuzol.execution.detached_runs import DetachedRunPoller, goal_has_active_run
from vuzol.leadership.actor import server_agent_principal
from vuzol.leadership.commands import LeadCommand
from vuzol.leadership.detached_runs import runs_context
from vuzol.leadership.persistence import ManagedGoal
from vuzol.leadership.service import LeadershipCommandService
from vuzol.leadership.work_kind import delivered_runs
from vuzol.storage.models import DetachedRun, Event, TransactionalOutbox
from vuzol.telegram.controls import TelegramControlService
from vuzol.telegram.domain import ControlUpdate, IngressStatus

pytestmark = [pytest.mark.postgresql, pytest.mark.anyio]


@pytest.fixture
def anyio_backend():
    return "asyncio"


class Bench:
    def __init__(self, factory, goal_id, tmp_path):
        self.factory, self.goal_id, self.root = factory, goal_id, tmp_path
        self.hub = FakeHub()
        self.now = datetime.now(UTC)
        self.updates = 0
        repository = tmp_path / "repositories" / PROJECT
        repository.mkdir(parents=True)
        self.controls = TelegramControlService(
            _runtime(tmp_path, repository, lead=True, discussion=False), factory
        )
        self.poller = DetachedRunPoller(
            factory,
            RoutedRuns(
                None,
                ComputeRuns(
                    compute_settings(),
                    data_root=tmp_path / "data",
                    secret_file_root=tmp_path,
                    environment=ENVIRONMENT,
                    adapter=self.hub.adapter(),
                ),
            ),
            owner="poller",
            poll_seconds=0,
            clock=lambda: self.now,
        )

    async def command(self, name, payload):
        async with self.factory() as session:
            version = (await session.get(ManagedGoal, self.goal_id)).version
        service = LeadershipCommandService(
            self.factory,
            enabled=True,
            default_branches={PROJECT: "main"},
            repository_paths={PROJECT: TEST_REPOSITORY_ROOT},
            compute=compute_settings(),
        )
        return await service.apply_agent(
            server_agent_principal(PROJECT),
            "worker",
            LeadCommand(
                name=name,
                project_id=PROJECT,
                goal_id=self.goal_id,
                expected_version=version,
                idempotency_key=str(uuid.uuid4()),
                payload=payload,
            ),
        )

    async def propose(self, **changes):
        result = await self.command("propose_compute_job", {**REQUEST, **changes})
        assert result.status == "applied", result.reason
        assert result.result["state"] == "proposed"
        self.run_id = uuid.UUID(result.result["detached_run_id"])
        return await self.run()

    async def press(self, action, *, user_id=OWNER):
        run = await self.run()
        self.updates += 1
        return await self.controls.accept(
            ControlUpdate(
                bot_id="main",
                update_id=self.updates,
                callback_query_id=str(self.updates),
                chat_id=run.chat_id,
                user_id=user_id,
                message_thread_id=run.thread_id,
                message_id=501,
                action_kind=action,
                detached_run_id=run.id,
            )
        )

    async def poll(self, **delta):
        self.now += timedelta(**delta)
        self.poller._next_scan = 0.0
        await self.poller.process_one()
        await self.poller.drain()
        return await self.run()

    async def run(self):
        async with self.factory() as session:
            return await session.get(DetachedRun, self.run_id)

    async def wakeups(self):
        async with self.factory() as session:
            items = await session.scalars(
                select(TransactionalOutbox)
                .where(
                    TransactionalOutbox.payload["wakeup_kind"].as_string() == "detached_run_event"
                )
                .order_by(TransactionalOutbox.created_at)
            )
            return [item.payload["run_event"] for item in items]


@asynccontextmanager
async def bench_on(dsn, tmp_path):
    async with _factory(dsn) as factory:
        yield Bench(factory, await _enable(factory, await _session(factory)), tmp_path)


async def test_from_proposal_to_hashed_files(postgres_dsn, tmp_path):
    async with bench_on(postgres_dsn, tmp_path) as bench:
        run = await bench.propose()
        # Nothing happens without the owner, however often the poller looks.
        for _ in range(3):
            run = await bench.poll(minutes=5)
        assert run.state == "proposed" and bench.hub.requests == []
        async with bench.factory() as session:
            assert await goal_has_active_run(session, bench.goal_id)
        assert (await bench.press("compute_job_go", user_id=OWNER + 1)).status is (
            IngressStatus.REJECTED
        )
        presses = await asyncio.gather(bench.press("compute_job_go"), bench.press("compute_job_go"))
        assert {p.status for p in presses} == {IngressStatus.HANDLED, IngressStatus.DUPLICATE}

        # The answer to the billed request is lost: the job is found again, not repeated.
        bench.hub.lose_submit_answer = True
        assert (await bench.poll()).container_id is None
        run = await bench.poll()
        assert (run.state, run.container_id) == ("running", JOB_ID)
        assert len(bench.hub.submits) == 1

        bench.hub.set("RUNNING", running_minutes=10)
        bench.hub.log = [
            f"token {JOB_TOKEN}",
            f"VUZOL_PROGRESS {json.dumps({'done': 30, 'total': 100, 'note': JOB_TOKEN})}",
        ]
        run = await bench.poll(minutes=10)
        assert (run.done_count, run.progress_note) == (30, "[скрыто]")
        assert 0.16 < float(run.spent_usd) < 0.2

        bench.hub.set("COMPLETED", running_minutes=20)
        bench.hub.deliver(**{"metrics__json": b'{"loss": 0.1}'})
        run = await bench.poll(minutes=10)
        assert (run.state, run.artifacts["total_files"]) == ("completed", 1)
        folder = f"compute-{run.id.hex[:12]}"
        outputs = tmp_path / "data" / PROJECT / "outputs"
        assert published(outputs) == {f"{folder}/metrics.json": b'{"loss": 0.1}'}
        assert await bench.wakeups() == ["milestone", "completed"]
        async with bench.factory() as session:
            context = await runs_context(session, PROJECT, (), compute_settings())
            (seen,) = context["runs"]
            assert seen["artifacts"]["files"][0]["sha256"]
            assert seen["compute"]["approved_by_owner"] is True and context["compute"]
            assert [r.id for r in await delivered_runs(session, bench.goal_id)] == [run.id]
            events = await session.scalars(
                select(Event).where(Event.entity_id == run.id).order_by(Event.created_at)
            )
            assert [e.new_state for e in events] == ["queued", "running", "completed"]
            await assert_no_token_anywhere(session)


async def assert_no_token_anywhere(session):
    tables = (
        await session.scalars(
            text("SELECT tablename FROM pg_tables WHERE schemaname = 'public' ORDER BY 1")
        )
    ).all()
    assert len(tables) > 50
    for table in tables:
        for token in (JOB_TOKEN, CONTROL_TOKEN):
            found = await session.scalar(
                text(f'SELECT count(*) FROM "{table}" AS t WHERE t::text LIKE :token'),  # noqa: S608
                {"token": f"%{token}%"},
            )
            assert found == 0, table


async def test_the_cap_stops_a_running_job(postgres_dsn, tmp_path):
    async with bench_on(postgres_dsn, tmp_path) as bench:
        await bench.propose(max_spend_usd=0.5)
        await bench.press("compute_job_go")
        await bench.poll()
        assert bench.hub.submits[0]["timeoutSeconds"] == 29 * 60
        bench.hub.set("RUNNING", running_minutes=10)
        assert (await bench.poll(minutes=10)).state == "running"
        bench.hub.set("RUNNING", running_minutes=29.5)
        run = await bench.poll(minutes=19)
        assert run.state == "failed"
        assert run.error_summary.startswith("Достигнут предел расходов: $0.50")
        assert bench.hub.jobs[JOB_ID]["status"]["stage"] == "CANCELED"
        assert await bench.wakeups() == ["failed"]


async def test_a_refusal_and_a_cancelled_goal_leave_nothing_to_approve(postgres_dsn, tmp_path):
    async with bench_on(postgres_dsn, tmp_path) as bench:
        await bench.propose()
        assert (await bench.command("propose_compute_job", REQUEST)).reason == (
            "compute_job_pending"
        )
        assert (await bench.press("compute_job_cancel")).reason == "compute_job_declined"
        assert await bench.wakeups() == ["cancelled"]
        await bench.propose()
        assert (await bench.command("cancel_goal", {})).status == "applied"
        assert (await bench.run()).state == "cancelled"
        assert (await bench.press("compute_job_go")).reason == "compute_job_decided"
        await bench.poll()
        assert bench.hub.requests == []


async def test_one_active_run_per_project_holds_for_approvals(postgres_dsn, tmp_path):
    async with bench_on(postgres_dsn, tmp_path) as bench:
        run = await bench.propose()
        started = await bench.command(
            "start_detached_run", {"title": "Локальный", "command": ["python", "job.py"]}
        )
        assert started.status == "applied", started.reason
        assert (await bench.press("compute_job_go")).reason == "compute_job_busy"
        run = await bench.run()
        assert (run.state, run.approved_at) == ("proposed", None)
        await bench.command("cancel_detached_run", {"run_id": started.result["detached_run_id"]})
        assert (await bench.press("compute_job_go")).reason == "compute_job_approved"


async def test_the_database_itself_refuses_an_unapproved_start(postgres_dsn, tmp_path):
    async with bench_on(postgres_dsn, tmp_path) as bench:
        run = await bench.propose()
        for values in (
            {"state": "queued"},
            {"state": "running", "approved_at": datetime.now(UTC)},
            {"state": "queued", "approved_at": datetime.now(UTC), "approved_by_user_id": OWNER + 1},
            {"max_spend_usd": None},
            {"compute_rate_micro_usd": None},
            {"compute_spec": None},
            {"compute_target": None},
        ):
            with pytest.raises(IntegrityError):
                async with bench.factory.begin() as session:
                    await session.execute(
                        update(DetachedRun).where(DetachedRun.id == run.id).values(**values)
                    )
