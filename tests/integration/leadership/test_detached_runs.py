"""Detached runs from the lead's command to their end, on PostgreSQL with a fake Docker."""
# ruff: noqa: RUF001

import asyncio
import json
import uuid
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta

import psycopg
import pytest
from alembic import command as alembic
from alembic.config import Config
from sqlalchemy import func, select
from tests.integration.leadership.test_managed_goal_flow import (
    CHAT,
    OWNER,
    PROJECT,
    TEST_REPOSITORY_ROOT,
    THREAD,
    _enable,
    _factory,
    _runtime,
    _session,
    _worker,
)
from tests.integration.leadership.test_plan_revisions import approve_plan, plan_items
from tests.integration.leadership.test_task_control import command

from vuzol.config import get_settings
from vuzol.execution.detached_runs import (
    BatchUsage,
    Collected,
    DetachedRunPoller,
    LaunchRefused,
    Observation,
    lock_project_outputs,
    outputs_held_by_run,
    parse_progress,
    recent_runs,
)
from vuzol.execution.sandbox import SandboxError
from vuzol.leadership.batches import propose_plan
from vuzol.leadership.detached_runs import runs_context
from vuzol.leadership.model import LeadDecision
from vuzol.leadership.persistence import ManagedGoal
from vuzol.leadership.service import plan_draft_from_payload
from vuzol.storage.models import DetachedRun, Event, TransactionalOutbox
from vuzol.storage.unit_of_work import UnitOfWork
from vuzol.telegram.controls import TelegramControlService
from vuzol.telegram.delivery import TelegramDeliveryService
from vuzol.telegram.detached_runs import card_html
from vuzol.telegram.domain import ControlUpdate, IngressStatus

pytestmark = [pytest.mark.postgresql, pytest.mark.anyio]

START = {"title": "Разбор архива", "command": ["python", "job.py"], "stall_timeout_seconds": 600}


@pytest.fixture
def anyio_backend():
    return "asyncio"


class Containers:
    """The node's Docker: it outlives every poller, as the real one outlives the executor."""

    def __init__(self):
        self.status, self.exit_code = "missing", None
        self.progress = None
        self.batch = None
        self.away = False
        self.refuse = None
        self.has_data = True
        self.launched = 0
        self.log = []

    def _reach(self):
        if self.away:
            raise SandboxError("node is away")

    def report(self, done, total=100, **fields):
        raw = json.dumps({"done": done, "total": total, **fields}).encode()
        self.progress = parse_progress(raw)

    async def launch(self, run):
        self._reach()
        if self.refuse:
            raise LaunchRefused(self.refuse)
        if self.status == "missing":
            self.status = "running"
            self.launched += 1
            self.environment = (run.resumed_from_id, run.checkpoint_path)
        return "c" * 64

    async def observe(self, run):
        self._reach()
        return Observation(self.status, self.exit_code, progress=self.progress, batch=self.batch)

    async def stop(self, run):
        self._reach()
        self.log.append("stop")
        if self.status == "missing":
            return False
        if self.status == "running":
            self.status, self.exit_code = "exited", 143
        return True

    async def log_tail(self, run):
        return "Traceback\nkey sk-secret"

    async def collect(self, run):
        self._reach()
        self.log.append("collect")
        return Collected(None if self.has_data else "Данных прогона на узле нет")

    async def cleanup(self, run):
        self._reach()
        self.log.append("cleanup")
        self.status = "missing"


class Bench:
    def __init__(self, factory, goal_id):
        self.factory, self.goal_id = factory, goal_id
        self.docker = Containers()
        self.now = datetime.now(UTC)
        self.draining = False
        self.restart()

    def restart(self):
        """A new executor process: nothing of the old one is left."""
        self.poller = DetachedRunPoller(
            self.factory,
            self.docker,
            owner="poller",
            poll_seconds=0,
            draining=lambda: self.draining,
            redaction_patterns=("sk-[a-z]+",),
            clock=lambda: self.now,
        )

    async def start(self, **changes):
        result = await command(
            self.factory, self.goal_id, "start_detached_run", {**START, **changes}
        )
        assert result.status == "applied", result.reason
        self.run_id = uuid.UUID(result.result["detached_run_id"])
        return self.run_id

    async def poll(self, **delta):
        self.now += timedelta(**delta)
        self.poller._next_scan = 0.0
        await self.poller.process_one()
        await self.poller.drain()
        return await self.run()

    async def run(self, run_id=None):
        async with self.factory() as session:
            return await session.get(DetachedRun, run_id or self.run_id)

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
async def bench_on(dsn):
    async with _factory(dsn) as factory:
        yield Bench(factory, await _enable(factory, await _session(factory)))


async def test_run_from_command_to_completion_wakes_only_on_events(postgres_dsn):
    async with bench_on(postgres_dsn) as bench:
        await bench.start()
        run = await bench.run()
        assert (run.state, run.node, run.chat_id, run.thread_id) == (
            "queued",
            "local",
            CHAT,
            THREAD,
        )
        assert len(run.code_commit) == 40 and run.goal_id == bench.goal_id
        run = await bench.poll()
        assert run.state == "running" and run.container_id and bench.docker.launched == 1
        for done in range(2, 101, 2):
            bench.docker.report(done)
            run = await bench.poll(minutes=1)
        assert await bench.wakeups() == ["milestone"] * 3
        bench.docker.status, bench.docker.exit_code = "exited", 0
        run = await bench.poll(minutes=1)
        assert (run.state, run.done_count, run.error_summary) == ("completed", 100, None)
        assert run.outputs_collected_at and run.finished_at
        assert bench.docker.log == ["stop", "collect", "cleanup"]
        await bench.poll(minutes=1)
        assert await bench.wakeups() == ["milestone"] * 3 + ["completed"]
        async with bench.factory() as session:
            kinds = list(
                await session.scalars(
                    select(Event.event_type)
                    .where(Event.entity_id == run.id)
                    .order_by(Event.created_at)
                )
            )
        assert kinds == ["detached_run.running", "detached_run.completed"]


async def test_one_active_run_per_project(postgres_dsn):
    async with bench_on(postgres_dsn) as bench:
        await bench.start()
        for _ in range(2):
            second = await command(bench.factory, bench.goal_id, "start_detached_run", START)
            assert (second.status, second.reason) == ("denied", "detached_run_active")
            await bench.poll()
        async with bench.factory() as session:
            assert await session.scalar(select(func.count()).select_from(DetachedRun)) == 1
        for change, reason in (
            ({"node": "mars"}, "detached_run_node_unknown"),
            ({"command": []}, "detached_run_invalid"),
            ({"command": ["--privileged"]}, "detached_run_invalid"),
            ({"max_duration_seconds": 10**9}, "detached_run_invalid"),
            ({"image": "evil"}, "detached_run_invalid"),
        ):
            bad = await command(
                bench.factory, bench.goal_id, "start_detached_run", {**START, **change}
            )
            assert (bad.status, bad.reason) == ("denied", reason)


async def test_restart_reattaches_and_a_crash_while_ending_is_finished(postgres_dsn):
    async with bench_on(postgres_dsn) as bench:
        await bench.start()
        await bench.poll()
        bench.docker.report(10)
        await bench.poll(minutes=1)
        bench.restart()
        bench.docker.report(20)
        run = await bench.poll(minutes=1)
        assert (run.state, run.done_count, bench.docker.launched) == ("running", 20, 1)

        # The process dies after the outcome is decided and before the data is home.
        bench.docker.status, bench.docker.exit_code = "exited", 0
        collect, bench.docker.collect = bench.docker.collect, None
        run = await bench.poll(minutes=1)
        assert (run.state, run.outcome) == ("running", "completed")
        assert await bench.wakeups() == []
        bench.docker.collect = collect
        bench.restart()
        run = await bench.poll(minutes=1)
        assert run.state == "completed" and await bench.wakeups() == ["completed"]


async def test_deploy_pauses_new_launches_but_not_running_ones(postgres_dsn):
    async with bench_on(postgres_dsn) as bench:
        await bench.start()
        bench.draining = True
        assert (await bench.poll()).state == "queued"
        bench.draining = False
        await bench.poll()
        bench.draining = True
        bench.docker.report(30)
        assert (await bench.poll(minutes=1)).done_count == 30


async def test_stall_keeps_the_log_and_resumes_from_the_checkpoint(postgres_dsn):
    async with bench_on(postgres_dsn) as bench:
        first_id = await bench.start()
        await bench.poll()
        early = await command(
            bench.factory, bench.goal_id, "resume_detached_run", {"run_id": str(first_id)}
        )
        assert early.reason == "detached_run_active"
        bench.docker.report(60, errors=2, checkpoint="ck.json")
        await bench.poll(minutes=1)
        assert (await bench.poll(minutes=9)).state == "running"
        first = await bench.poll(minutes=2)
        assert first.state == "stalled" and first.checkpoint_path == "/data/outputs/ck.json"
        assert first.error_summary.startswith("Нет прогресса дольше 10 мин\nTraceback")
        assert "sk-secret" not in first.error_summary
        assert await bench.wakeups() == ["milestone", "stalled"]

        bench.docker.progress = None
        resumed = await command(
            bench.factory, bench.goal_id, "resume_detached_run", {"run_id": str(first_id)}
        )
        assert resumed.status == "applied"
        bench.run_id = uuid.UUID(resumed.result["detached_run_id"])
        second = await bench.poll()
        assert bench.docker.environment == (first_id, "/data/outputs/ck.json")
        assert (second.done_count, second.base_count, second.last_milestone_percent) == (60, 60, 50)
        assert second.command == START["command"] and second.progress_path != first.progress_path
        # What the predecessor reported is not news.
        bench.docker.report(62, errors=2)
        await bench.poll(minutes=1)
        assert await bench.wakeups() == ["milestone", "stalled"]


async def test_total_limit_and_unreachable_node(postgres_dsn):
    async with bench_on(postgres_dsn) as bench:
        await bench.start(max_duration_seconds=3600)
        await bench.poll()
        bench.docker.report(10)
        await bench.poll(minutes=5)
        # An unreachable node is not a stall: nobody knows what the program is doing.
        bench.docker.away = True
        run = await bench.poll(minutes=40)
        assert (run.state, run.outcome) == ("running", None)
        bench.poller._due.clear()
        run = await bench.poll(minutes=30)
        assert (run.state, run.outcome) == ("running", "failed")
        bench.docker.away = False
        bench.poller._due.clear()
        run = await bench.poll(minutes=1)
        assert run.state == "failed" and "Превышен предельный срок: 1 ч" in run.error_summary
        assert bench.docker.log == ["stop", "collect", "cleanup"]


async def test_node_that_never_returns_does_not_hold_the_project(postgres_dsn):
    async with bench_on(postgres_dsn) as bench:
        await bench.start()
        await bench.poll()
        await command(
            bench.factory, bench.goal_id, "cancel_detached_run", {"run_id": str(bench.run_id)}
        )
        bench.docker.away = True
        assert (await bench.poll()).state == "running"
        bench.poller._due.clear()
        run = await bench.poll(hours=7)
        assert run.state == "cancelled" and "мог остаться" in run.error_summary
        assert run.outputs_collected_at is None and bench.docker.status == "running"
        assert await bench.wakeups() == ["cancelled"]

        # The node is back: the forgotten program is stopped once, its data stays there.
        bench.docker.away = False
        for _ in range(3):
            bench.poller._due.clear()
            await bench.poll()
        assert bench.docker.log == ["stop"] and bench.docker.status == "exited"
        assert await bench.wakeups() == ["cancelled"]


async def test_refused_launch_and_lost_data_fail(postgres_dsn):
    async with bench_on(postgres_dsn) as bench:
        bench.docker.refuse = "нет образа"
        await bench.start()
        run = await bench.poll()
        assert (run.state, run.error_summary) == ("failed", "Не удалось запустить: нет образа")
        assert "collect" not in bench.docker.log
        bench.docker.refuse = None
        await bench.start()
        await bench.poll()
        bench.docker.status, bench.docker.exit_code = "exited", 0
        bench.docker.has_data = False
        run = await bench.poll()
        assert (run.state, run.error_summary) == ("failed", "Данных прогона на узле нет")


async def test_error_spike_wakes_once_per_milestone_band(postgres_dsn):
    async with bench_on(postgres_dsn) as bench:
        await bench.start()
        await bench.poll()
        for done in (5, 6, 7, 8):
            bench.docker.report(done, 1000, errors=done * 10)
            await bench.poll(minutes=1)
        assert await bench.wakeups() == ["error_spike"]


async def test_outputs_have_one_writer(postgres_dsn):
    async with bench_on(postgres_dsn) as bench:
        await bench.start()
        async with bench.factory() as session:
            assert not await outputs_held_by_run(session, PROJECT)
        # A step being prepared holds the lock; admission waits for it instead of racing.
        async with bench.factory() as session:
            await lock_project_outputs(session, PROJECT)
            waiting = asyncio.create_task(bench.poll())
            await asyncio.sleep(0.3)
            assert (await bench.run()).state == "queued"
            await session.rollback()
        assert (await waiting).state == "running"
        async with bench.factory() as session:
            assert await outputs_held_by_run(session, PROJECT)


def _press(run, update_id, user_id=OWNER):
    return ControlUpdate(
        bot_id="main",
        update_id=update_id,
        callback_query_id=f"cb-{update_id}",
        chat_id=CHAT,
        user_id=user_id,
        message_thread_id=THREAD,
        message_id=501,
        action_kind="detached_run_stop",
        detached_run_id=run.id,
    )


async def test_one_card_is_edited_and_its_button_stops_the_run(postgres_dsn, tmp_path):
    class Client:
        def __init__(self):
            self.sent, self.edits = [], []

        async def send_message(self, *, html, callback_buttons, **_kwargs):
            self.sent.append((html, callback_buttons))
            return 501

        async def edit_message(self, *, message_id, html, callback_buttons, **_kwargs):
            assert message_id == 501
            self.edits.append((html, callback_buttons))

    async with bench_on(postgres_dsn) as bench:
        client = Client()
        delivery = TelegramDeliveryService(
            bench.factory,
            client,
            owner="d",
            lease_seconds=30,
            max_attempts=3,
            retry_min_seconds=1,
            retry_max_seconds=2,
        )

        async def deliver():
            while await delivery.deliver_one():
                pass

        await bench.start()
        await deliver()
        run = await bench.poll()
        await deliver()
        cards = [html for html, _ in client.sent if "Разбор архива" in html]
        assert len(cards) == 1 and run.id == bench.run_id
        assert (await bench.run()).card_message_id == 501
        before = len(client.edits)
        # Ordinary progress within a minute is one redraw, not one per poll.
        for done in range(1, 9):
            bench.docker.report(done)
            await bench.poll(seconds=5)
            await deliver()
        assert len(client.edits) - before == 1

        repo = tmp_path / "repositories" / PROJECT
        repo.mkdir(parents=True)
        controls = TelegramControlService(
            _runtime(tmp_path, repo, lead=True, discussion=False), bench.factory
        )
        stranger = await controls.accept(_press(run, 1, user_id=OWNER + 1))
        assert stranger.status is IngressStatus.REJECTED
        presses = await asyncio.gather(
            controls.accept(_press(run, 2)), controls.accept(_press(run, 3))
        )
        assert {p.status for p in presses} == {IngressStatus.HANDLED, IngressStatus.DUPLICATE}
        await deliver()
        assert "Останавливаю" in client.edits[-1][0] and client.edits[-1][1] == ()
        run = await bench.poll()
        await deliver()
        assert run.state == "cancelled" and "stop" in bench.docker.log
        assert client.edits[-1][0].startswith("⏹")
        assert len([html for html, _ in client.sent if "Разбор архива" in html]) == 1
        assert await bench.wakeups() == ["cancelled"]
        late = await controls.accept(_press(run, 4))
        assert (late.status, late.reason) == (IngressStatus.DUPLICATE, "detached_run_ended")


class QuietLead:
    """Answers every wakeup with nothing to do."""

    def __init__(self, reply=""):
        self.reply, self.seen = reply, []

    async def decide(self, snapshot):
        self.seen.append(snapshot)
        return LeadDecision(reply=self.reply, profile_id="lead")


async def _drain(worker):
    for _ in range(20):
        if not await worker.process_one():
            return
    raise AssertionError("the lead never comes to rest")


async def test_goal_waits_for_its_run_without_turns_or_questions(postgres_dsn):
    async with bench_on(postgres_dsn) as bench:
        lead = QuietLead()
        worker = _worker(bench.factory, lead)
        await bench.start()
        await bench.poll()
        await _drain(worker)
        async with bench.factory() as session:
            goal = await session.get(ManagedGoal, bench.goal_id)
            assert (goal.lifecycle, goal.waiting_reason) == ("active", None)
        done = await command(bench.factory, bench.goal_id, "propose_completion", {})
        assert (done.status, done.reason) == ("waiting", "detached_run_active")
        turns = len(lead.seen)
        for step in range(1, 24):
            bench.docker.report(step)
            await bench.poll(minutes=1)
        await _drain(worker)
        assert len(lead.seen) == turns

        lead.reply = "Четверть готова."
        bench.docker.report(25)
        await bench.poll(minutes=1)
        await _drain(worker)
        assert len(lead.seen) == turns + 1
        context = lead.seen[-1].result_context
        assert context["event"]["run_event"] == "milestone"
        (view,) = context["detached_runs"]["runs"]
        assert (view["percent"], view["state"]) == (25, "running")
        assert context["detached_runs"]["nodes"] == ["local"]
        async with bench.factory() as session:
            reply = await session.scalar(
                select(TransactionalOutbox).where(
                    TransactionalOutbox.idempotency_key.like("lead:reply:%")
                )
            )
            assert "Четверть готова." in json.dumps(reply.payload, ensure_ascii=False)
            goal = await session.get(ManagedGoal, bench.goal_id)
            assert goal.lifecycle == "active"


async def test_cancelling_the_goal_stops_its_run_but_a_pause_does_not(postgres_dsn):
    async with bench_on(postgres_dsn) as bench:
        await bench.start()
        await bench.poll()
        paused = await command(bench.factory, bench.goal_id, "pause_goal", {})
        assert paused.status == "applied"
        assert (await bench.run()).outcome is None
        # The owner's stop reaches a paused goal's run as well.
        await command(bench.factory, bench.goal_id, "cancel_goal", {})
        assert (await bench.run()).outcome == "cancelled"
        assert (await bench.poll()).state == "cancelled"
        async with bench.factory() as session:
            (view,) = await recent_runs(session, PROJECT)
            assert (view["state"], view["resumable"]) == ("cancelled", False)
            assert await recent_runs(session, "other") == []


# --- model access ---

BATCH = {"batch_profile": "pi-opencode-go-a", "max_requests": 10_000}


async def propose(bench, *profiles):
    """A plan whose items name these batch profiles; it still waits for the owner."""
    plan = plan_items(len(profiles))
    for item, profile in zip(plan["items"], profiles, strict=True):
        item["batch_profile"] = profile
    async with UnitOfWork(bench.factory) as uow:
        goal = await uow.session.get(ManagedGoal, bench.goal_id, with_for_update=True)
        await propose_plan(
            uow, goal, plan_draft_from_payload({"plan": plan}), repository_path=TEST_REPOSITORY_ROOT
        )


async def test_model_access_needs_an_approved_item_with_the_same_profile(postgres_dsn):
    async with bench_on(postgres_dsn) as bench:

        async def denied(**changes):
            result = await command(
                bench.factory, bench.goal_id, "start_detached_run", {**START, **changes}
            )
            assert result.status == "denied"
            return result.reason

        assert await denied(**BATCH) == "detached_run_batch_not_approved"
        await propose(bench, None, "pi-opencode-go-a")
        # Proposed is not approved.
        assert await denied(**BATCH) == "detached_run_batch_not_approved"
        assert (await approve_plan(bench.factory, bench.goal_id)).code == "applied"
        for changes, reason in (
            ({**BATCH, "batch_profile": "inbox-flash-a"}, "detached_run_batch_not_approved"),
            ({**BATCH, "max_requests": 50_001}, "detached_run_invalid"),
            ({**BATCH, "max_requests": 0}, "detached_run_invalid"),
            ({"max_requests": 100}, "detached_run_invalid"),
        ):
            assert await denied(**changes) == reason
        async with bench.factory() as session:
            goal = await session.get(ManagedGoal, bench.goal_id)
            view = await runs_context(session, PROJECT, (), goal=goal)
        assert view["batch_profiles"] == ["pi-opencode-go-a"]

        await bench.start(**{**BATCH, "max_requests": 50_000})
        run = await bench.run()
        assert (run.batch_profile, run.max_requests) == ("pi-opencode-go-a", 50_000)


async def test_an_offline_run_needs_no_plan_and_gets_no_model(postgres_dsn):
    async with bench_on(postgres_dsn) as bench:
        await bench.start()
        run = await bench.run()
        assert (run.batch_profile, run.max_requests, run.batch_requests) == (None, None, 0)


async def test_usage_reaches_the_record_the_card_and_the_lead(postgres_dsn):
    async with bench_on(postgres_dsn) as bench:
        await propose(bench, None, "pi-opencode-go-a")
        await approve_plan(bench.factory, bench.goal_id)
        await bench.start(batch_profile="pi-opencode-go-a")
        assert (await bench.run()).max_requests == 5_000
        await bench.poll()
        bench.docker.batch = BatchUsage(4_000, 9_000_000, 700_000)
        await bench.poll(minutes=1)
        # A new executor starts from the row; a look without totals takes nothing away.
        bench.restart()
        bench.docker.batch = None
        run = await bench.poll(minutes=1)
        assert (run.batch_requests, run.batch_input_tokens) == (4_000, 9_000_000)

        # The cap is used up: the program saves its place and gives up.
        bench.docker.report(60, checkpoint="ck.json")
        bench.docker.batch = BatchUsage(5_000, 11_000_000, 900_000, 2)
        bench.docker.status, bench.docker.exit_code = "exited", 1
        run = await bench.poll(minutes=1)
        assert run.state == "failed" and bench.docker.log == ["stop", "collect", "cleanup"]
        assert (run.batch_requests, run.batch_output_tokens, run.batch_unmetered) == (
            5_000,
            900_000,
            2,
        )
        assert "запросов 5000 из 5000, токенов: 11,0 млн на входе" in run.result_summary
        assert "запросов 5000 из 5000" in card_html(run, bench.now)
        async with bench.factory() as session:
            (view,) = await recent_runs(session, PROJECT)
        assert view["batch"] == {
            "profile": "pi-opencode-go-a",
            "requests": 5_000,
            "max_requests": 5_000,
            "input_tokens": 11_000_000,
            "output_tokens": 900_000,
            "answers_without_usage": 2,
        }

        resumed = await command(
            bench.factory, bench.goal_id, "resume_detached_run", {"run_id": str(run.id)}
        )
        assert resumed.status == "applied"
        again = await bench.run(uuid.UUID(resumed.result["detached_run_id"]))
        assert (again.batch_profile, again.max_requests, again.batch_requests) == (
            "pi-opencode-go-a",
            5_000,
            0,
        )


def test_batch_migration_round_trip(postgres_dsn, monkeypatch):
    monkeypatch.setenv("VUZOL_DATABASE_DSN_REFERENCE", "env:VUZOL_DATABASE_DSN")
    monkeypatch.setenv("VUZOL_DATABASE_DSN", postgres_dsn)
    get_settings.cache_clear()
    config = Config("alembic.ini")
    dsn = postgres_dsn.replace("+psycopg", "", 1)
    insert = (
        "INSERT INTO detached_runs (id, project_id, goal_id, owner_user_id, chat_id, thread_id, "
        "title, command, node, container_name, code_commit, progress_path, state, "
        "stall_timeout_seconds, max_duration_seconds{columns}) VALUES (gen_random_uuid(), 'p', "
        "gen_random_uuid(), 1, 1, 1, 't', '[]', 'local', 'c', 'x', 'p', 'completed', 60, 60"
        "{values})"
    )
    batch = ", batch_profile, max_requests"
    try:
        alembic.downgrade(config, "c6e8a0b2d4f7")  # pragma: allowlist secret
        with psycopg.connect(dsn) as connection:
            connection.execute(insert.format(columns="", values=""))
        alembic.upgrade(config, "head")
        with psycopg.connect(dsn) as connection:
            old = connection.execute(
                "SELECT batch_profile, max_requests, batch_requests, batch_unmetered "
                "FROM detached_runs"
            ).fetchall()
            assert old == [(None, None, 0, 0)]
            connection.execute(insert.format(columns=batch, values=", 'm', 50000"))
            for values in (", 'm', NULL", ", NULL, 5", ", 'm', 0", ", 'm', 50001"):
                with pytest.raises(psycopg.errors.CheckViolation), connection.transaction():
                    connection.execute(insert.format(columns=batch, values=values))
        alembic.downgrade(config, "c6e8a0b2d4f7")  # pragma: allowlist secret
        with psycopg.connect(dsn) as connection:
            assert connection.execute("SELECT count(*) FROM detached_runs").fetchone() == (2,)
    finally:
        alembic.upgrade(config, "head")
        get_settings.cache_clear()
