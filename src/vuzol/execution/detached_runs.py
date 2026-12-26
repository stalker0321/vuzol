"""Long jobs in their own container, watched instead of waited for.

An agent turn cannot hold a job of hours: it dies with the executor's restart, and its
heartbeat proves only that something is alive. Here the job is a row in PostgreSQL and a
container on the node's own Docker. The program writes small JSON progress to
``$VUZOL_PROGRESS_FILE``; a poller compares it with the container's state, keeps one Telegram
card current and wakes the project lead only on a milestone, an error spike or the end.

The order of ending a run makes every crash repeatable: decide the ``outcome`` and commit it,
stop the container, bring the data home, remove the leftovers, and only then leave the
``running`` state that keeps other writers off the project's outputs.
"""
# ruff: noqa: RUF001

from __future__ import annotations

import asyncio
import hashlib
import json
import re
import time
import uuid
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import PurePosixPath
from typing import Any, Literal, Protocol

from sqlalchemy import ColumnElement, func, select, text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from vuzol.leadership.wakeups import enqueue_goal_wakeup
from vuzol.observability import get_logger
from vuzol.storage.models import (
    DetachedRun,
    Event,
    Step,
    SupervisedProcess,
    TransactionalOutbox,
    Worktree,
)
from vuzol.storage.types import DeliveryStatus, ProcessStatus

ACTIVE_STATES = ("queued", "running")
# An external job also waits for the owner's button first; nothing exists for it until then.
OPEN_STATES = ("proposed", *ACTIVE_STATES)
LOCAL_NODE = "local"
OUTPUTS = PurePosixPath("/data/outputs")
CARD_ROLE = "detached_run_card"
WAKEUP_KIND = "detached_run_event"
CONTAINER_PREFIX = "vuzol-detached-"

MILESTONE_STEP = 25
# A spike: this many errors since the last milestone, and this share of the work since then.
ERROR_SPIKE_COUNT = 20
ERROR_SPIKE_SHARE = 0.2

PROGRESS_BYTES = 64 * 1024
_COUNT_LIMIT = 2**53
_NOTE_CHARS = 500
_PATH_CHARS = 500
_LOG_CHARS = 1_500

LAUNCH_DEADLINE = timedelta(minutes=30)
# How long an unreachable node may keep a decided run (and the project's outputs) open.
FINISH_DEADLINE = timedelta(hours=6)
UNSEEN_AFTER = timedelta(minutes=10)
WAITING_NOTE = "Ждёт свободной машины"
_CARD_SECONDS = 60.0
_SCAN_SECONDS = 2.0
_MAX_BACKOFF_SECONDS = 300.0

RunEvent = Literal["milestone", "error_spike"]
_LOG = get_logger(__name__)


# --- progress -------------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class Progress:
    done: int
    total: int | None = None
    errors: int = 0
    checkpoint: str | None = None
    note: str | None = None
    digest: str = ""


def outputs_path(value: object) -> str | None:
    """A normalized path below /data/outputs; relative paths start there."""
    if not isinstance(value, str) or not value.strip() or "\0" in value:
        return None
    path = OUTPUTS / value.strip()
    if ".." in path.parts or path == OUTPUTS or OUTPUTS not in path.parents:
        return None
    return str(path) if len(str(path)) <= _PATH_CHARS else None


def _count(value: object) -> int | None:
    if isinstance(value, bool) or not isinstance(value, int) or not 0 <= value <= _COUNT_LIMIT:
        return None
    return value


def parse_progress(raw: bytes | None) -> Progress | None:
    """The program's progress file, or None when it is absent, half written or malformed."""
    if not raw or len(raw) > PROGRESS_BYTES:
        return None
    try:
        data = json.loads(raw)
    except (ValueError, RecursionError):
        return None
    done = _count(data.get("done")) if isinstance(data, dict) else None
    if done is None:
        return None
    note = data.get("note")
    # PostgreSQL text cannot hold NUL.
    note = " ".join(note.replace("\0", "").split())[:_NOTE_CHARS] if isinstance(note, str) else ""
    return Progress(
        done=done,
        total=_count(data.get("total")) or None,
        errors=_count(data.get("errors")) or 0,
        checkpoint=outputs_path(data.get("checkpoint")),
        note=note or None,
        digest=hashlib.sha256(raw).hexdigest(),
    )


def percent(done: int, total: int | None) -> int | None:
    return None if not total else min(100, done * 100 // total)


def milestone(done: int, total: int | None) -> int:
    """The last passed milestone. The end is its own event, so 100 is not one."""
    share = percent(done, total) or 0
    return min(share // MILESTONE_STEP * MILESTONE_STEP, 100 - MILESTONE_STEP)


def eta_seconds(run: DetachedRun, now: datetime) -> int | None:
    """Time left at the pace of this very run; what a predecessor did does not count."""
    if run.started_at is None or run.last_progress_at is None or not run.total_count:
        return None
    own, left = run.done_count - run.base_count, run.total_count - run.done_count
    elapsed = (run.last_progress_at - run.started_at).total_seconds()
    if own <= 0 or left < 0 or elapsed <= 0:
        return None
    since = max(0.0, (now - run.last_progress_at).total_seconds())
    return max(0, round(left * elapsed / own - since))


def record_progress(run: DetachedRun, progress: Progress, now: datetime) -> RunEvent | None:
    """Take over new progress; the event worth waking the lead for, if there is one.

    Only a changed file counts as progress, so a frozen program is a stall even while its
    container is up.
    """
    if progress.digest == run.progress_digest:
        return None
    total = progress.total or run.total_count
    if progress.done < run.done_count:
        # The program counts from the start again: pace and milestones start over with it.
        run.base_count = run.error_base_done = progress.done
        run.error_base_count = progress.errors
        run.last_milestone_percent = milestone(progress.done, total)
    run.progress_digest = progress.digest
    run.last_progress_at = now
    run.done_count = progress.done
    run.total_count = total
    run.error_count = progress.errors
    run.progress_note = progress.note
    run.checkpoint_path = progress.checkpoint or run.checkpoint_path
    errors = run.error_count - run.error_base_count
    handled = max(run.done_count - run.error_base_done, errors)
    spike = errors >= ERROR_SPIKE_COUNT and errors >= handled * ERROR_SPIKE_SHARE
    reached = milestone(run.done_count, run.total_count)
    if spike:
        return "error_spike"
    if reached > run.last_milestone_percent:
        run.last_milestone_percent = reached
        run.error_base_done, run.error_base_count = run.done_count, run.error_count
        return "milestone"
    return None


# --- one observation ------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class BatchUsage:
    """What the run's proxy has counted since it started."""

    requests: int
    input_tokens: int
    output_tokens: int
    unmetered: int = 0


@dataclass(frozen=True, slots=True)
class Observation:
    status: Literal["running", "exited", "missing"]
    exit_code: int | None = None
    oom_killed: bool = False
    progress: Progress | None = None
    # External jobs: queued for hardware, what was billed so far, why it ended.
    waiting: bool = False
    spent_usd: Decimal | None = None
    reason: str | None = None
    batch: BatchUsage | None = None


@dataclass(frozen=True, slots=True)
class Collected:
    """How bringing the data home ended; ``problem`` means that it stayed where it was."""

    problem: str | None = None
    artifacts: dict[str, Any] | None = None


def duration_text(seconds: float) -> str:
    minutes = max(1, round(seconds / 60))
    if minutes < 60:
        return f"{minutes} мин"
    hours, minutes = divmod(minutes, 60)
    if hours < 48:
        return f"{hours} ч {minutes} мин" if minutes else f"{hours} ч"
    days, hours = divmod(hours, 24)
    return f"{days} д {hours} ч" if hours else f"{days} д"


def usd(amount: Decimal) -> str:
    return f"${amount.quantize(Decimal('0.01'))}"


def record_batch(run: DetachedRun, usage: BatchUsage | None) -> None:
    """Take over the proxy's totals; they never go back."""
    if usage is None:
        return
    run.batch_requests = max(run.batch_requests, usage.requests)
    run.batch_input_tokens = max(run.batch_input_tokens, usage.input_tokens)
    run.batch_output_tokens = max(run.batch_output_tokens, usage.output_tokens)
    run.batch_unmetered = max(run.batch_unmetered, usage.unmetered)


def tokens_text(count: int) -> str:
    if count < 1_000:
        return str(count)
    if count < 1_000_000:
        return f"{count // 1_000} тыс."
    return f"{count / 1_000_000:.1f} млн".replace(".", ",")


def batch_text(run: DetachedRun) -> str:
    """Model calls in one line, for the card and the lead."""
    text = (
        f"запросов {run.batch_requests} из {run.max_requests}, "
        f"токенов: {tokens_text(run.batch_input_tokens)} на входе, "
        f"{tokens_text(run.batch_output_tokens)} на выходе"
    )
    if run.batch_unmetered:
        text += f" (ещё {run.batch_unmetered} ответов без счёта токенов)"
    return text


def over_budget(run: DetachedRun) -> bool:
    return (
        run.max_spend_usd is not None
        and run.spent_usd is not None
        and run.spent_usd >= run.max_spend_usd
    )


def _budget_reason(run: DetachedRun) -> str:
    assert run.max_spend_usd is not None
    return f"Достигнут предел расходов: {usd(run.max_spend_usd)}"


def decide(run: DetachedRun, outcome: str, now: datetime, reason: str | None = None) -> None:
    """Settle how the run ends. The first decision stands."""
    if run.outcome is not None:
        return
    run.outcome, run.outcome_at = outcome, now
    if reason is not None:
        run.error_summary = reason


def observe(run: DetachedRun, seen: Observation, now: datetime) -> RunEvent | None:
    """Apply one look at the container; may decide the run's outcome.

    The program's own exit comes first: after a long outage a job that finished in time must
    not be reported as late or stalled.
    """
    run.last_seen_at = now
    if seen.spent_usd is not None:
        run.spent_usd = max(seen.spent_usd, run.spent_usd or Decimal(0))
    record_batch(run, seen.batch)
    if seen.waiting:
        # Neither limit runs, and nothing is billed, until the target has a machine.
        run.started_at = run.last_progress_at = now
        run.progress_note = WAITING_NOTE
        return None
    if run.progress_note == WAITING_NOTE:
        run.progress_note = None
    event = record_progress(run, seen.progress, now) if seen.progress is not None else None
    started = run.started_at or now
    if seen.status == "missing":
        decide(run, "failed", now, seen.reason or "Контейнер пропал с узла до окончания работы")
    elif seen.status == "exited":
        if seen.exit_code == 0:
            decide(run, "completed", now)
        elif over_budget(run):
            decide(run, "failed", now, _budget_reason(run))
        elif seen.oom_killed:
            decide(run, "failed", now, "Программе не хватило памяти")
        elif seen.reason is not None:
            decide(run, "failed", now, seen.reason)
        else:
            decide(run, "failed", now, f"Программа завершилась с кодом {seen.exit_code}")
    elif over_budget(run):
        decide(run, "failed", now, _budget_reason(run))
    elif now - started >= timedelta(seconds=run.max_duration_seconds):
        limit = duration_text(run.max_duration_seconds)
        decide(run, "failed", now, f"Превышен предельный срок: {limit}")
    elif now - (run.last_progress_at or started) >= timedelta(seconds=run.stall_timeout_seconds):
        limit = duration_text(run.stall_timeout_seconds)
        decide(run, "stalled", now, f"Нет прогресса дольше {limit}")
    return None if run.outcome is not None else event


# --- durable state --------------------------------------------------------------------------


def container_name(run_id: uuid.UUID) -> str:
    # The deploy runner recognizes detached containers by this prefix and does not wait.
    return f"{CONTAINER_PREFIX}{run_id.hex[:12]}"


def progress_path(run_id: uuid.UUID) -> str:
    # One per run: a continuation must not read its predecessor's last progress as its own.
    return str(OUTPUTS / f".vuzol-progress-{run_id.hex[:12]}.json")


async def lock_project_outputs(session: AsyncSession, project_id: str) -> None:
    """Serialize whoever is about to become a writer of the project's outputs."""
    await session.execute(
        select(func.pg_advisory_xact_lock(func.hashtextextended(f"outputs:{project_id}", 0)))
    )


async def outputs_held_by_run(session: AsyncSession, project_id: str) -> bool:
    return (
        await session.scalar(
            select(DetachedRun.id)
            .where(DetachedRun.project_id == project_id, DetachedRun.state == "running")
            .limit(1)
        )
        is not None
    )


async def _outputs_held_by_step(session: AsyncSession, project_id: str) -> bool:
    """A coding sandbox of the project is up, or its remote outputs are still coming back."""
    return (
        await session.scalar(
            select(SupervisedProcess.id)
            .join(Worktree, Worktree.id == SupervisedProcess.worktree_id)
            .join(Step, Step.id == SupervisedProcess.step_id)
            .where(
                Worktree.project_id == project_id,
                Step.step_type.not_in(("execute_agent", "review")),
                SupervisedProcess.status.in_(
                    (ProcessStatus.STARTING, ProcessStatus.RUNNING, ProcessStatus.TERMINATING)
                ),
            )
            .limit(1)
        )
        is not None
    )


async def goal_has_active_run(session: AsyncSession, goal_id: uuid.UUID) -> bool:
    """The goal's own run is going, or waits for the owner's approval.

    Its events, not idleness, bring the next lead turn.
    """
    return (
        await session.scalar(
            select(DetachedRun.id)
            .where(DetachedRun.goal_id == goal_id, DetachedRun.state.in_(OPEN_STATES))
            .limit(1)
        )
        is not None
    )


async def enqueue_card(session: AsyncSession, run: DetachedRun, *, force: bool = True) -> None:
    """Ask for the run's one card to be redrawn. It is rendered from the row at delivery.

    Without ``force`` a card that already waits for delivery is enough.
    """
    if not force:
        waiting = await session.scalar(
            select(TransactionalOutbox.id)
            .where(
                TransactionalOutbox.destination == "telegram",
                TransactionalOutbox.linked_entity_id == run.id,
                TransactionalOutbox.status == DeliveryStatus.PENDING,
            )
            .limit(1)
        )
        if waiting is not None:
            return
    run.card_revision = (run.card_revision or 0) + 1
    session.add(
        TransactionalOutbox(
            destination="telegram",
            operation_type="send_message",
            linked_entity_type="detached_run",
            linked_entity_id=run.id,
            idempotency_key=f"telegram:detached_run:{run.id}:{run.card_revision}",
            payload={
                "role": CARD_ROLE,
                "detached_run_id": str(run.id),
                "chat_id": run.chat_id,
                "message_thread_id": run.thread_id,
            },
            status=DeliveryStatus.PENDING,
        )
    )
    await session.flush()


async def _wake_lead(session: AsyncSession, run: DetachedRun, event: str, key: str) -> None:
    await enqueue_goal_wakeup(
        session,
        goal_id=run.goal_id,
        idempotency_key=f"lead:detached-run:{run.id}:{key}",
        package_id=None,
        kind=WAKEUP_KIND,
        extra={"detached_run_id": str(run.id), "run_event": event},
    )


def record_state(session: AsyncSession, run: DetachedRun, previous: str | None, actor: str) -> None:
    session.add(
        Event(
            entity_type="detached_run",
            entity_id=run.id,
            event_type=f"detached_run.{run.state}",
            actor_type="system",
            actor_id=actor,
            previous_state=previous,
            new_state=run.state,
            payload={
                "project_id": run.project_id,
                "goal_id": str(run.goal_id),
                "node": run.node,
                "done": run.done_count,
                "total": run.total_count,
                "errors": run.error_count,
                **(
                    {
                        "compute_target": run.compute_target,
                        "spent_usd": str(run.spent_usd or 0),
                        "max_spend_usd": str(run.max_spend_usd),
                        "approved_by_user_id": run.approved_by_user_id,
                    }
                    if run.compute_target is not None
                    else {}
                ),
                **({"batch": _batch_view(run)} if run.batch_profile is not None else {}),
            },
        )
    )


async def finish(session: AsyncSession, run: DetachedRun, now: datetime, *, actor: str) -> None:
    """The decided outcome becomes the state, with its card and one lead wakeup."""
    assert run.outcome is not None
    previous, run.state = run.state, run.outcome
    run.finished_at = now
    counted = f"{run.done_count} из {run.total_count}" if run.total_count else str(run.done_count)
    summary = f"Обработано {counted}, ошибок {run.error_count}."
    if previous == "proposed":
        summary = "Не запускался: запуск не одобрен."
    elif run.compute_target is not None:
        files = (run.artifacts or {}).get("total_files", 0)
        summary += (
            f" Получено файлов: {files}. Потрачено примерно {usd(run.spent_usd or Decimal(0))}."
        )
    if run.batch_profile is not None:
        summary += f" Модель {run.batch_profile}: {batch_text(run)}."
    run.result_summary = f"{summary} {run.progress_note}" if run.progress_note else summary
    record_state(session, run, previous, actor)
    await enqueue_card(session, run)
    await _wake_lead(session, run, run.state, "finished")


async def request_cancel(session: AsyncSession, run: DetachedRun, *, actor: str) -> bool:
    """Decide that a run ends now; the caller holds its row lock. False: already ending."""
    if run.state not in OPEN_STATES or run.outcome is not None:
        return False
    now = datetime.now(UTC)
    decide(run, "cancelled", now)
    if run.state in {"proposed", "queued"}:
        # Nothing was started, so there is nothing to stop.
        await finish(session, run, now, actor=actor)
    else:
        await enqueue_card(session, run)
    return True


async def cancel_goal_runs(session: AsyncSession, goal_id: uuid.UUID, *, actor: str) -> None:
    runs = await session.scalars(
        select(DetachedRun)
        .where(DetachedRun.goal_id == goal_id, DetachedRun.state.in_(OPEN_STATES))
        .with_for_update()
        .execution_options(populate_existing=True)
    )
    for run in runs:
        await request_cancel(session, run, actor=actor)


# --- poller ---------------------------------------------------------------------------------


class LaunchRefused(ValueError):
    """The run cannot start as described; trying again will not help."""


class RunContainers(Protocol):
    """Docker on every known node. Each call may be repeated after a crash.

    An unreachable node raises; it is never reported as a missing container.
    """

    async def launch(self, run: DetachedRun) -> str: ...

    async def observe(self, run: DetachedRun) -> Observation: ...

    async def stop(self, run: DetachedRun) -> bool:
        """Stop the container if there is one; False when there is none."""
        ...

    async def log_tail(self, run: DetachedRun) -> str: ...

    async def collect(self, run: DetachedRun) -> Collected:
        """Bring the outputs home, or say why that can never succeed."""
        ...

    async def cleanup(self, run: DetachedRun) -> None: ...


class DetachedRunPoller:
    """The executor lane that carries every active run one step further.

    Nothing about a run lives here: a fresh process finds the active rows and goes on from
    what PostgreSQL and the node's Docker say.
    """

    def __init__(
        self,
        factory: async_sessionmaker[AsyncSession],
        containers: RunContainers,
        *,
        owner: str,
        poll_seconds: float = 15,
        per_node: int = 1,
        draining: Callable[[], bool] = lambda: False,
        redaction_patterns: tuple[str, ...] = (),
        clock: Callable[[], datetime] = lambda: datetime.now(UTC),
    ) -> None:
        self._factory = factory
        self._containers = containers
        self._owner = owner
        self._poll_seconds = poll_seconds
        self._per_node = per_node
        self._draining = draining
        self._redactions = tuple(re.compile(pattern) for pattern in redaction_patterns)
        self._clock = clock
        self._next_scan = 0.0
        # Scheduling only; losing it means polling once too early.
        self._due: dict[uuid.UUID, float] = {}
        self._failures: dict[uuid.UUID, int] = {}
        self._stopping: set[uuid.UUID] = set()
        self._card_at: dict[uuid.UUID, float] = {}
        self._silenced: set[uuid.UUID] = set()
        self._tasks: dict[uuid.UUID, asyncio.Task[None]] = {}

    async def process_one(self) -> bool:
        """Start due work and return; copying one run's data must not hold up the others."""
        for run_id in [key for key, task in self._tasks.items() if task.done()]:
            self._tasks.pop(run_id)
        now = time.monotonic()
        if now < self._next_scan:
            return False
        self._next_scan = now + _SCAN_SECONDS
        try:
            async with self._factory() as session:
                rows = (
                    await session.execute(
                        select(DetachedRun.id, DetachedRun.outcome)
                        .where(DetachedRun.state.in_(ACTIVE_STATES) | _abandoned())
                        .order_by(DetachedRun.created_at)
                    )
                ).all()
        except Exception:  # the lane shares the executor's fate; it must outlive a bad query
            _LOG.warning("detached run scan failed", exc_info=True)
            return False
        self._forget({row.id for row in rows})
        for run_id, outcome in rows:
            if outcome is not None and run_id not in self._stopping:
                # A press of the Stop button does not wait for the next poll.
                self._stopping.add(run_id)
                self._due.pop(run_id, None)
            if run_id in self._silenced:
                continue
            if run_id not in self._tasks and self._due.get(run_id, 0.0) <= now:
                self._tasks[run_id] = asyncio.create_task(self._step(run_id))
        return False

    async def aclose(self) -> None:
        for task in self._tasks.values():
            task.cancel()
        await asyncio.gather(*self._tasks.values(), return_exceptions=True)
        self._tasks.clear()

    async def drain(self) -> None:
        """Wait for the work already started (tests and orderly shutdown)."""
        await asyncio.gather(*self._tasks.values())

    def _forget(self, active: set[uuid.UUID]) -> None:
        for known in (self._due, self._failures, self._card_at):
            for run_id in known.keys() - active:
                del known[run_id]
        self._stopping &= active
        self._silenced &= active

    async def _step(self, run_id: uuid.UUID) -> None:
        try:
            await self.advance(run_id)
        except Exception as error:  # an unreachable node must not stop the lane
            failures = self._failures.get(run_id, 0) + 1
            self._failures[run_id] = failures
            backoff = min(_MAX_BACKOFF_SECONDS, self._poll_seconds * 2 ** min(failures - 1, 10))
            self._due[run_id] = time.monotonic() + backoff
            _LOG.warning(
                "detached run step failed",
                extra={"event": "executor.detached_run_failed", "run_id": str(run_id)},
                exc_info=True,
            )
            try:
                await self._give_up_if_late(run_id, error)
            except Exception:
                _LOG.warning("detached run deadline check failed", exc_info=True)
        else:
            self._failures.pop(run_id, None)
            self._due[run_id] = time.monotonic() + self._poll_seconds

    async def advance(self, run_id: uuid.UUID) -> None:
        """One step of one run, from whatever point a previous process left it at."""
        async with self._factory() as guard:
            # Two executors overlap for a moment during a restart; the lock goes with the
            # connection, so a killed one leaves nothing behind.
            if not await guard.scalar(
                text("SELECT pg_try_advisory_xact_lock(hashtextextended(:key, 0))"),
                {"key": f"detached-run:{run_id}"},
            ):
                return
            run = await self._read(run_id)
            if run is None:
                return
            if run.state not in ACTIVE_STATES:
                # Its node came back after we gave up on it: the program must not go on, but
                # the container and its data stay for the owner to look at.
                await self._containers.stop(run)
                self._silenced.add(run_id)
                return
            if run.state == "queued" and not await self._admit(run_id):
                return
            run = await self._read(run_id)
            if run is None or run.state != "running":
                return
            if run.outcome is None and run.container_id is None:
                run = await self._launch(run)
            if run.outcome is None:
                run = await self._look(run)
            if run.outcome is not None:
                await self._end(run)

    async def _read(self, run_id: uuid.UUID) -> DetachedRun | None:
        async with self._factory() as session:
            return await session.get(DetachedRun, run_id)

    async def _locked(self, session: AsyncSession, run_id: uuid.UUID) -> DetachedRun:
        run = await session.get(DetachedRun, run_id, with_for_update=True)
        if run is None:
            raise LookupError("detached run disappeared")
        return run

    async def _admit(self, run_id: uuid.UUID) -> bool:
        """Queued to running once nothing else writes the outputs and the node has room."""
        if self._draining():
            return False
        async with self._factory.begin() as session:
            # One admission at a time, whatever the project: the node's capacity is shared.
            await session.execute(
                select(func.pg_advisory_xact_lock(func.hashtextextended("detached-admission", 0)))
            )
            project_id = await session.scalar(
                select(DetachedRun.project_id).where(DetachedRun.id == run_id)
            )
            if project_id is None:
                return False
            await lock_project_outputs(session, project_id)
            run = await self._locked(session, run_id)
            if run.state != "queued":
                return run.state == "running"
            busy = await session.scalar(
                select(func.count())
                .select_from(DetachedRun)
                .where(DetachedRun.node == run.node, DetachedRun.state == "running")
            )
            if int(busy or 0) >= self._per_node or await _outputs_held_by_step(session, project_id):
                return False
            run.state = "running"
            run.started_at = self._clock()
            record_state(session, run, "queued", self._owner)
            await enqueue_card(session, run)
            return True

    async def _launch(self, run: DetachedRun) -> DetachedRun:
        try:
            container_id = await self._containers.launch(run)
        except LaunchRefused as error:
            async with self._factory.begin() as session:
                row = await self._locked(session, run.id)
                decide(row, "failed", self._clock(), f"Не удалось запустить: {error}")
            return row
        async with self._factory.begin() as session:
            row = await self._locked(session, run.id)
            now = self._clock()
            row.container_id = container_id
            row.started_at = row.last_progress_at = row.last_seen_at = now
            await enqueue_card(session, row)
        return row

    async def _look(self, run: DetachedRun) -> DetachedRun:
        seen = await self._containers.observe(run)
        async with self._factory.begin() as session:
            row = await self._locked(session, run.id)
            if row.outcome is not None:
                # Stopped while we were looking; keep the last numbers.
                if seen.progress is not None:
                    record_progress(row, seen.progress, self._clock())
                record_batch(row, seen.batch)
                return row
            before = _shown(row)
            band = row.last_milestone_percent
            unseen = _unseen(row, self._clock())
            event = observe(row, seen, self._clock())
            if event == "milestone":
                await _wake_lead(session, row, event, f"milestone:{row.last_milestone_percent}")
            elif event == "error_spike":
                # At most one per milestone band: a steady error rate is one piece of news.
                await _wake_lead(session, row, event, f"errors:{band}")
            if row.outcome is not None or event is not None or unseen:
                self._card_at[row.id] = time.monotonic()
                await enqueue_card(session, row)
            elif _shown(row) != before and self._card_due(row.id):
                await enqueue_card(session, row, force=False)
        return row

    def _card_due(self, run_id: uuid.UUID) -> bool:
        now = time.monotonic()
        if now - self._card_at.get(run_id, -_CARD_SECONDS) < _CARD_SECONDS:
            return False
        self._card_at[run_id] = now
        return True

    async def _end(self, run: DetachedRun) -> None:
        """Stop, collect, clean up, and only then let go of the project's outputs."""
        existed = await self._containers.stop(run)
        if existed:
            await self._last_words(run)
        if run.outputs_collected_at is None and (existed or run.container_id is not None):
            collected = await self._containers.collect(run)
            async with self._factory.begin() as session:
                row = await self._locked(session, run.id)
                if collected.problem is not None:
                    row.error_summary = _joined(row.error_summary, collected.problem)
                    row.outcome = "failed" if row.outcome == "completed" else row.outcome
                else:
                    row.outputs_collected_at = self._clock()
                    row.artifacts = collected.artifacts
        await self._containers.cleanup(run)
        async with self._factory.begin() as session:
            row = await self._locked(session, run.id)
            await finish(session, row, self._clock(), actor=self._owner)

    async def _last_words(self, run: DetachedRun) -> None:
        """The final progress of a stopped program, and why a failed one died."""
        seen = await self._containers.observe(run)
        tail = ""
        if run.outcome in {"failed", "stalled"} and "\n" not in (run.error_summary or ""):
            tail = self._redacted(await self._containers.log_tail(run))
        async with self._factory.begin() as session:
            row = await self._locked(session, run.id)
            if seen.progress is not None:
                record_progress(row, seen.progress, self._clock())
            record_batch(row, seen.batch)
            if seen.spent_usd is not None:
                row.spent_usd = max(seen.spent_usd, row.spent_usd or Decimal(0))
            if tail:
                row.error_summary = f"{row.error_summary}\n{tail}"

    def _redacted(self, log: str) -> str:
        kept = [
            "[скрыто]" if any(p.search(line) for p in self._redactions) else line
            for line in log.replace("\0", "").splitlines()
        ]
        return "\n".join(kept).strip()[-_LOG_CHARS:]

    async def _give_up_if_late(self, run_id: uuid.UUID, error: Exception) -> None:
        """A node that stays away may not hold the project forever."""
        async with self._factory.begin() as session:
            run = await session.get(DetachedRun, run_id, with_for_update=True)
            if run is None or run.state != "running":
                return
            now = self._clock()
            started = run.started_at or now
            if run.outcome is not None:
                if now - (run.outcome_at or now) < FINISH_DEADLINE:
                    return
                run.outcome = "failed" if run.outcome == "completed" else run.outcome
                if run.outputs_collected_at is None:
                    if run.compute_target is not None:
                        lost = (
                            "Не удалось остановить задание или забрать файлы: проверь его на "
                            f"стороне исполнителя, файлы в папке vuzol/{run.id.hex}"
                        )
                    elif run.node == LOCAL_NODE:
                        lost = f"Docker не ответил, контейнер {run.container_name} мог остаться"
                    else:
                        lost = (
                            "Данные не удалось забрать, они остались на узле "
                            f"{run.node}, том {run.container_name}-outputs"
                        )
                    run.error_summary = _joined(run.error_summary, lost)
                await finish(session, run, now, actor=self._owner)
            elif run.container_id is None:
                if now - started >= LAUNCH_DEADLINE:
                    decide(run, "failed", now, f"Не удалось запустить на узле: {error}"[:300])
                    await enqueue_card(session, run)
            elif now - started >= timedelta(seconds=run.max_duration_seconds):
                limit = duration_text(run.max_duration_seconds)
                decide(run, "failed", now, f"Превышен предельный срок: {limit}, узел недоступен")
                await enqueue_card(session, run)
            elif _unseen(run, now) and self._card_due(run_id):
                await enqueue_card(session, run, force=False)


def _abandoned() -> ColumnElement[bool]:
    """Ended runs whose container may still be going: the node was away until the deadline."""
    return (
        # A proxy may be left even where the program was never started.
        (DetachedRun.container_id.is_not(None) | DetachedRun.batch_profile.is_not(None))
        & DetachedRun.outputs_collected_at.is_(None)
        & (DetachedRun.finished_at > func.now() - timedelta(days=30))
    )


def _joined(first: str | None, second: str) -> str:
    """The new reason goes on the first line, which is the one the card shows."""
    if not first:
        return second
    head, _, rest = first.partition("\n")
    return f"{head}. {second}" + (f"\n{rest}" if rest else "")


def _shown(run: DetachedRun) -> tuple[object, ...]:
    share = percent(run.done_count, run.total_count)
    spent = usd(run.spent_usd) if run.spent_usd is not None else None
    done = run.done_count if share is None else share
    return (done, run.error_count, run.progress_note, spent, run.batch_requests)


def _unseen(run: DetachedRun, now: datetime) -> bool:
    return run.last_seen_at is not None and now - run.last_seen_at >= UNSEEN_AFTER


# --- views ----------------------------------------------------------------------------------


def resumable(run: DetachedRun) -> bool:
    return (
        # An external job costs money: another one needs its own approval.
        run.compute_target is None
        and run.state in {"stalled", "failed", "cancelled"}
        and run.checkpoint_path is not None
        and run.outputs_collected_at is not None
    )


def _batch_view(run: DetachedRun) -> dict[str, Any]:
    return {
        "profile": run.batch_profile,
        "requests": run.batch_requests,
        "max_requests": run.max_requests,
        "input_tokens": run.batch_input_tokens,
        "output_tokens": run.batch_output_tokens,
        "answers_without_usage": run.batch_unmetered,
    }


def run_view(run: DetachedRun, now: datetime) -> dict[str, Any]:
    """What the lead and diagnostics see. Notes and errors come from the program: data only."""
    view: dict[str, Any] = {
        "id": str(run.id),
        "goal_id": str(run.goal_id),
        "title": run.title,
        "command": run.command,
        "node": run.node,
        "state": run.state,
        "done": run.done_count,
        "total": run.total_count,
        "percent": percent(run.done_count, run.total_count),
        "errors": run.error_count,
        "note": run.progress_note,
        "checkpoint": run.checkpoint_path,
        "resumable": resumable(run),
        "code_commit": run.code_commit,
        "resumed_from": str(run.resumed_from_id) if run.resumed_from_id else None,
        "started_at": _iso(run.started_at),
        "finished_at": _iso(run.finished_at),
    }
    if run.compute_target is not None:
        view["compute"] = {
            "target": run.compute_target,
            **(run.compute_spec or {}),
            "max_spend_usd": str(run.max_spend_usd),
            "spent_usd": str(run.spent_usd or 0),
            "approved_by_owner": run.approved_at is not None,
        }
        view["artifacts"] = run.artifacts
    if run.batch_profile is not None:
        view["batch"] = _batch_view(run)
    if run.state in ACTIVE_STATES:
        view["ending_as"] = run.outcome
        view["eta_seconds"] = eta_seconds(run, now)
        view["last_progress_at"] = _iso(run.last_progress_at)
        view["last_seen_at"] = _iso(run.last_seen_at)
        view["stall_timeout_seconds"] = run.stall_timeout_seconds
        view["max_duration_seconds"] = run.max_duration_seconds
    if run.error_summary:
        view["error"] = run.error_summary
    return {key: value for key, value in view.items() if value is not None}


def _iso(moment: datetime | None) -> str | None:
    return moment.isoformat(timespec="seconds") if moment is not None else None


async def recent_runs(
    session: AsyncSession, project_id: str | None, *, limit: int = 5
) -> list[dict[str, Any]]:
    """Active runs first, then the newest finished ones."""
    query = select(DetachedRun)
    if project_id is not None:
        query = query.where(DetachedRun.project_id == project_id)
    rows = await session.scalars(
        query.order_by(
            DetachedRun.state.in_(OPEN_STATES).desc(), DetachedRun.created_at.desc()
        ).limit(limit)
    )
    now = datetime.now(UTC)
    return [{**run_view(run, now), "project_id": run.project_id} for run in rows]
