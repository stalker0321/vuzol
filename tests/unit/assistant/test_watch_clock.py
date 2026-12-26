"""A watch knows the time and what it found before, and may keep to a time of day."""

from __future__ import annotations

import json
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock
from zoneinfo import ZoneInfo

import pytest
from pydantic import ValidationError

from vuzol.assistant import service
from vuzol.assistant.schemas import WATCH_PROMPT, WatchTask, WatchVerdict
from vuzol.assistant.service import AssistantWorker, watch_due
from vuzol.config.settings import AssistantSettings

AMSTERDAM = ZoneInfo("Europe/Amsterdam")
PAYLOAD = {
    "watch_id": "w1",
    "seq": 3,
    "chat_id": 1,
    "thread_id": 2,
    "topic": "Бесплатные игры",
    "condition": "появилась новая бесплатная игра",
    "queries": ["epic free game"],
    "interval_hours": 24,
}


@pytest.fixture
def anyio_backend() -> str:
    return "asyncio"


class Harness:
    def __init__(self, monkeypatch: pytest.MonkeyPatch, verdict: WatchVerdict | None = None):
        self.jobs: list[dict[str, Any]] = []
        self.model = SimpleNamespace(ask=AsyncMock(return_value=verdict))

        async def schedule(session: Any, **job: Any) -> None:
            self.jobs.append(job)

        @asynccontextmanager
        async def begin() -> AsyncIterator[AsyncMock]:
            yield AsyncMock()

        monkeypatch.setattr(service, "schedule", schedule)
        self.worker = AssistantWorker(
            SimpleNamespace(begin=begin),  # type: ignore[arg-type]
            AssistantSettings(timezone="Europe/Amsterdam"),
            model=self.model,  # type: ignore[arg-type]
            projects=lambda: [],
            submit=AsyncMock(),
            send=AsyncMock(),
            clear_buttons=AsyncMock(),
        )

    async def check(self, **payload: Any) -> dict[str, Any]:
        await self.worker._watch_check({**PAYLOAD, **payload})
        seen: dict[str, Any] = json.loads(self.model.ask.await_args.kwargs["user"])
        return seen

    def operations(self) -> list[str]:
        return [job["operation"] for job in self.jobs]


@pytest.mark.anyio
async def test_a_check_sees_the_clock_and_the_last_result_and_passes_its_own_on(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    run = Harness(monkeypatch, WatchVerdict(matched=False, summary="Сейчас Control до 27.12"))
    seen = await run.check(last_summary="Сейчас Celeste до 26.12")
    assert seen["last_summary"] == "Сейчас Celeste до 26.12"
    assert list(seen)[-1] == "now"
    assert abs(datetime.fromisoformat(seen["now"]) - datetime.now(UTC)) < timedelta(minutes=2)
    (job,) = run.jobs
    assert job["operation"] == "watch_check" and job["delay"] == 24 * 3600
    assert job["payload"]["seq"] == 4
    assert job["payload"]["last_summary"] == "Сейчас Control до 27.12"


@pytest.mark.anyio
async def test_an_empty_summary_keeps_the_memory_and_old_watches_start_without_one(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    run = Harness(monkeypatch, WatchVerdict(matched=False, summary=" "))
    await run.check(last_summary="Сейчас Celeste")
    assert run.jobs[0]["payload"]["last_summary"] == "Сейчас Celeste"
    assert (await run.check())["last_summary"] is None


@pytest.mark.anyio
@pytest.mark.parametrize(
    "ends,keep,operations",
    [
        (timedelta(hours=5), False, ["reply"]),
        (timedelta(hours=5), True, ["reply", "watch_check"]),
        (None, False, ["reply"]),
        # Over already: nothing is announced and the watch goes on.
        (timedelta(minutes=-10), False, ["watch_check"]),
    ],
)
async def test_an_expired_offer_is_never_announced(
    monkeypatch: pytest.MonkeyPatch,
    ends: timedelta | None,
    keep: bool,
    operations: list[str],
) -> None:
    verdict = WatchVerdict(
        matched=True,
        summary="Control бесплатно",
        valid_until=None if ends is None else datetime.now(UTC) + ends,
        keep_watching=keep,
    )
    run = Harness(monkeypatch, verdict)
    await run.check()
    assert run.operations() == operations
    assert "still be valid at now" in WATCH_PROMPT


@pytest.mark.anyio
async def test_the_next_check_keeps_the_time_of_day(monkeypatch: pytest.MonkeyPatch) -> None:
    run = Harness(monkeypatch, WatchVerdict(matched=False))
    await run.check(local_time="17:05")
    (job,) = run.jobs
    due = (datetime.now(UTC) + timedelta(seconds=job["delay"])).astimezone(AMSTERDAM)
    assert abs(due - due.replace(hour=17, minute=5, second=0, microsecond=0)) < timedelta(minutes=1)
    assert job["payload"]["local_time"] == "17:05"


@pytest.mark.anyio
async def test_a_new_watch_stores_its_time_and_tells_the_owner(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    run = Harness(monkeypatch)
    entry: Any = SimpleNamespace(id=uuid.uuid4(), chat_id=1, message_thread_id=2)
    watch = WatchTask(topic="Игры", condition="новая", queries=["q"], local_time="17:05")
    line = await run.worker._add_watch(AsyncMock(), entry, watch, "k")
    assert "каждый день в 17:05" in line
    assert run.jobs[0]["payload"]["local_time"] == "17:05"
    assert 0 < run.jobs[0]["delay"] <= 25 * 3600

    plain = watch.model_copy(update={"local_time": None})
    assert "каждые 24ч" in await run.worker._add_watch(AsyncMock(), entry, plain, "k")
    assert run.jobs[1]["delay"] == 24 * 3600


def local(*parts: int) -> datetime:
    return datetime(*parts, tzinfo=AMSTERDAM)  # type: ignore[arg-type, misc]


@pytest.mark.parametrize(
    "now,hours,first,due",
    [
        # The first check is the next time the clock shows it.
        (local(2026, 12, 26, 12, 0), 24, True, local(2026, 12, 26, 17, 5)),
        (local(2026, 12, 26, 17, 3), 24, True, local(2026, 12, 26, 17, 5)),
        (local(2026, 12, 26, 18, 0), 168, True, local(2026, 12, 27, 17, 5)),
        # A check that ran on time, a little late or a moment early.
        (local(2026, 12, 26, 17, 6), 24, False, local(2026, 12, 27, 17, 5)),
        (local(2026, 12, 26, 19, 40), 24, False, local(2026, 12, 27, 17, 5)),
        (local(2026, 12, 26, 17, 4, 59), 24, False, local(2026, 12, 27, 17, 5)),
        # Held up until the next morning: that day's check still happens.
        (local(2026, 12, 27, 9, 0), 24, False, local(2026, 12, 27, 17, 5)),
        (local(2026, 12, 26, 17, 6), 168, False, local(2027, 1, 2, 17, 5)),
        # Less than a day still means daily.
        (local(2026, 12, 26, 17, 6), 6, False, local(2026, 12, 27, 17, 5)),
        # Clocks change on 2027-03-28 and 2026-10-25: the local time stays.
        (local(2027, 3, 27, 17, 6), 24, False, local(2027, 3, 28, 17, 5)),
        (local(2026, 10, 24, 17, 6), 24, False, local(2026, 10, 25, 17, 5)),
    ],
)
def test_a_time_of_day_never_drifts(now: datetime, hours: int, first: bool, due: datetime) -> None:
    result = watch_due(now.astimezone(UTC), hours, "17:05", AMSTERDAM, first=first)
    assert result == due.astimezone(UTC)


def test_without_a_time_of_day_the_interval_counts_from_now() -> None:
    now = datetime(2026, 12, 26, 12, 34, tzinfo=UTC)
    assert watch_due(now, 6, None, AMSTERDAM) == now + timedelta(hours=6)


@pytest.mark.parametrize("value", ["24:00", "7:05", "17:60", "17:05:00", "вечером"])
def test_a_time_of_day_is_hours_and_minutes(value: str) -> None:
    with pytest.raises(ValidationError):
        WatchTask(topic="t", condition="c", queries=["q"], local_time=value)
