"""Weekly limit usage attribution and the ``/stats`` card."""

# ruff: noqa: RUF001

from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock
from uuid import uuid4

import pytest

from tests.unit.providers._test_subscription_limits_helpers import _cli_profile
from vuzol.config.models import TopicConfig, TopicKind
from vuzol.config.registries import ProfileRegistry
from vuzol.providers.quota import QuotaWindow
from vuzol.providers.subscription_limits import (
    LimitWindow,
    SubscriptionLimitSnapshot,
    extract_weekly_usage,
    usage_day_for,
)
from vuzol.storage.models import SubscriptionLimitSampleRow
from vuzol.telegram.adapter import control_update
from vuzol.telegram.controls import TelegramControlService
from vuzol.telegram.domain import ControlUpdate, IngressStatus, MessageUpdate
from vuzol.telegram.ingress import TelegramIngressService
from vuzol.telegram.limit_stats import AccountWeeklyStats, compute_account_weekly_stats

# Monday 10:00 in Amsterdam: the weekly cycle starts here.
START = datetime(2026, 12, 21, 9, 0, tzinfo=UTC)
RESET = START + timedelta(days=7)
MON, TUE, WED = date(2026, 12, 21), date(2026, 12, 22), date(2026, 12, 23)


@dataclass(frozen=True)
class _Sample:
    observed_at: datetime
    weekly_used_percent: float
    weekly_reset_at: datetime | None = RESET


def _stats(
    samples: list[_Sample],
    *,
    current: float,
    now: datetime,
    reset_at: datetime | None = RESET,
) -> AccountWeeklyStats:
    return compute_account_weekly_stats(
        samples,
        current_used=current,
        current_reset_at=reset_at,
        window_seconds=7 * 86400,
        now=now,
    )


@pytest.mark.parametrize(
    ("moment", "day"),
    [
        # Winter, UTC+1.
        (datetime(2026, 12, 22, 2, 59, tzinfo=UTC), date(2026, 12, 21)),
        (datetime(2026, 12, 22, 3, 0, tzinfo=UTC), date(2026, 12, 22)),
        # The night the clocks move forward, then summer UTC+2.
        (datetime(2026, 3, 29, 1, 59, tzinfo=UTC), date(2026, 3, 28)),
        (datetime(2026, 3, 29, 2, 0, tzinfo=UTC), date(2026, 3, 29)),
        # The night they move back.
        (datetime(2026, 10, 25, 2, 59, tzinfo=UTC), date(2026, 10, 24)),
        (datetime(2026, 10, 25, 3, 0, tzinfo=UTC), date(2026, 10, 25)),
        # Naive timestamps are UTC.
        (datetime(2026, 12, 22, 3, 0), date(2026, 12, 22)),
    ],
)
def test_usage_day_starts_at_four_in_amsterdam(moment: datetime, day: date) -> None:
    assert usage_day_for(moment) == day


def _snapshot(
    weekly: LimitWindow, *, windows: tuple[QuotaWindow, ...] = (), ok: bool = True
) -> SubscriptionLimitSnapshot:
    return SubscriptionLimitSnapshot(
        profile_id="claude-a",
        company="Anthropic / Claude",
        plan_label="Max",
        five_hour=LimitWindow(None, None, available=False),
        weekly=weekly,
        observed_at=datetime.now(UTC),
        ok=ok,
        windows=windows,
    )


def test_extract_weekly_usage_reads_both_snapshot_shapes() -> None:
    empty = LimitWindow(None, None, available=False)
    assert extract_weekly_usage(_snapshot(LimitWindow(87, RESET))) == (13.0, RESET)

    window = QuotaWindow(id="weekly", used_percent=12.5, reset_at=RESET, status="ok", scope_id="go")
    assert extract_weekly_usage(_snapshot(empty, windows=(window,))) == (12.5, RESET)
    assert extract_weekly_usage(_snapshot(empty)) is None
    assert extract_weekly_usage(_snapshot(LimitWindow(87, RESET), ok=False)) is None


def test_usage_right_after_a_reset_belongs_to_that_day() -> None:
    stats = _stats(
        [_Sample(START + timedelta(minutes=10), 3)], current=3, now=START + timedelta(hours=2)
    )

    assert stats.days == ((MON, 3.0),)
    assert stats.unattributed_percent == 0
    assert stats.remaining_percent == 97


def test_mid_cycle_start_keeps_earlier_usage_unattributed() -> None:
    samples = [
        _Sample(START + timedelta(days=1), 13),
        _Sample(START + timedelta(days=1, hours=2), 17),
    ]
    stats = _stats(samples, current=20, now=START + timedelta(days=2))

    assert stats.unattributed_percent == 13
    assert stats.days == ((MON, 0.0), (TUE, 4.0), (WED, 3.0))


def test_usage_accumulates_across_the_four_oclock_boundary() -> None:
    samples = [
        _Sample(START + timedelta(minutes=5), 1),
        _Sample(datetime(2026, 12, 22, 2, 59, tzinfo=UTC), 5),
        _Sample(datetime(2026, 12, 22, 3, 0, tzinfo=UTC), 8),
    ]
    stats = _stats(samples, current=10, now=START + timedelta(days=2))

    assert stats.days == ((MON, 5.0), (TUE, 3.0), (WED, 2.0))


def test_reset_time_jitter_is_not_a_reset() -> None:
    jitter = timedelta(seconds=30)
    samples = [
        _Sample(START + timedelta(minutes=5), 10),
        _Sample(START + timedelta(days=1), 20, RESET + jitter),
        _Sample(START + timedelta(days=2), 30, RESET - jitter),
    ]
    stats = _stats(samples, current=30, now=START + timedelta(days=2))

    assert stats.days == ((MON, 10.0), (TUE, 10.0), (WED, 10.0))
    assert stats.unattributed_percent == 0


@pytest.mark.parametrize("new_reset", [RESET, None])
def test_a_real_reset_starts_a_new_cycle(new_reset: datetime | None) -> None:
    # A jumped reset time, or a drop after the previous reset time has passed.
    samples = [
        _Sample(START - timedelta(days=2), 60, START),
        _Sample(START - timedelta(days=1), 90, START),
        _Sample(START + timedelta(minutes=10), 2, new_reset),
    ]
    stats = _stats(samples, current=5, now=START + timedelta(days=1), reset_at=new_reset)

    assert sum(used for _day, used in stats.days) + stats.unattributed_percent == 5
    assert dict(stats.days)[TUE] == 3


def test_a_stored_reading_from_an_ended_cycle_is_not_shown_as_current() -> None:
    stats = _stats(
        [_Sample(START - timedelta(days=1), 90, START)],
        current=90,
        now=START + timedelta(hours=1),
        reset_at=START,
    )

    assert stats.remaining_percent is None
    assert stats.days == ((MON, 0.0),)
    assert stats.unattributed_percent == 0


class _Uow:
    def __init__(self) -> None:
        self.session = MagicMock()
        self.session.scalars = AsyncMock(return_value=[])
        self.inbox = MagicMock()
        self.inbox.receive_once = AsyncMock(return_value=(uuid4(), True))
        self.inbox.mark_processed = AsyncMock()
        self.outbox = MagicMock()
        self.outbox.enqueue = AsyncMock()

    async def __aenter__(self) -> "_Uow":
        return self

    async def __aexit__(self, *_args: object) -> None:
        return None

    def enqueued(self) -> list[dict[str, Any]]:
        return [call.kwargs for call in self.outbox.enqueue.await_args_list]


@pytest.fixture
def uow(monkeypatch: pytest.MonkeyPatch) -> _Uow:
    fake = _Uow()
    monkeypatch.setattr("vuzol.telegram.limit_stats.UnitOfWork", lambda _factory: fake)
    return fake


def _runtime(kind: TopicKind, state: Path) -> MagicMock:
    runtime = MagicMock()
    runtime.settings.allowed_chat_ids = {-100}
    runtime.settings.allowed_user_ids = {42}
    runtime.registries.topics.resolve.return_value = TopicConfig(
        chat_id=-100,
        message_thread_id=5,
        kind=kind,
        project_id="vuzol" if kind is TopicKind.PROJECT else None,
        accepts_new_tasks=False,
        default_workflow="simple_model_task",
    )
    runtime.registries.profiles = ProfileRegistry([_cli_profile("claude-a", "claude", state)])
    return runtime


def _message() -> MessageUpdate:
    return MessageUpdate(
        bot_id="main",
        update_id=12,
        chat_id=-100,
        message_thread_id=5,
        message_id=31,
        user_id=42,
        text="/stats@vuzol_bot",
    )


@pytest.mark.anyio
async def test_stats_command_sends_a_card_and_deletes_the_command(
    uow: _Uow, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    now = datetime.now(UTC)
    reset = now + timedelta(days=3)
    monkeypatch.setattr("vuzol.telegram.ingress.validate_message", lambda *a, **k: None)
    monkeypatch.setattr(
        "vuzol.telegram.limit_stats.load_subscription_limits",
        AsyncMock(return_value=(_snapshot(LimitWindow(83, reset)),)),
    )
    uow.session.scalars.return_value = [
        SubscriptionLimitSampleRow(
            profile_id="claude-a",
            observed_at=now - timedelta(days=age),
            weekly_used_percent=used,
            weekly_reset_at=reset,
        )
        for age, used in ((2, 13.0), (1, 17.0))
    ]
    service = TelegramIngressService(_runtime(TopicKind.TASK_DASHBOARD, tmp_path), MagicMock())

    result = await service.accept_message(_message())

    assert result.status is IngressStatus.HANDLED
    card, delete = uow.enqueued()
    assert card["operation_type"] == "send_message"
    assert card["payload"]["callback_buttons"] == (
        (
            ("• 📊 Лимиты", "v3:st:t:limits"),
            ("🎯 Эффективность", "v3:st:t:outcomes"),
            ("⚡ Кэш и расход", "v3:st:t:usage"),
        ),
        (("🔄 Обновить", "v3:st:t:limits"), ("❌", "v3:st:close")),
    )
    assert card["payload"]["message_id"] is None
    html = card["payload"]["html"]
    assert "Расход недельных лимитов" in html
    assert "остаток 83%" in html
    assert "До начала сбора: 13%" in html
    assert "+4%" in html
    assert delete["operation_type"] == "delete_message"
    assert delete["payload"]["message_id"] == 31


@pytest.mark.anyio
async def test_stats_command_is_refused_in_other_topics(
    uow: _Uow, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr("vuzol.telegram.ingress.validate_message", lambda *a, **k: None)
    service = TelegramIngressService(_runtime(TopicKind.PROJECT, tmp_path), MagicMock())

    result = await service.accept_message(_message())

    assert result.status is IngressStatus.REJECTED
    uow.outbox.enqueue.assert_not_awaited()


@pytest.mark.anyio
async def test_close_button_deletes_the_stats_card(uow: _Uow, tmp_path: Path) -> None:
    query = SimpleNamespace(
        id="cb",
        data="v3:st:close",
        message=SimpleNamespace(chat=SimpleNamespace(id=-100), message_thread_id=5, message_id=77),
    )
    update = SimpleNamespace(
        update_id=13, callback_query=query, effective_user=SimpleNamespace(id=42)
    )
    press = control_update(update, "main")  # type: ignore[arg-type]
    assert isinstance(press, ControlUpdate)
    assert (press.action_kind, press.message_id) == ("stats_close", 77)
    service = TelegramControlService(_runtime(TopicKind.TASK_DASHBOARD, tmp_path), MagicMock())

    result = await service.accept(press)

    assert (result.status, result.reason) == (IngressStatus.HANDLED, "stats_closed")
    (delete,) = uow.enqueued()
    assert delete["operation_type"] == "delete_message"
    assert delete["payload"] == {
        "role": "user_command_delete",
        "chat_id": -100,
        "message_thread_id": 5,
        "message_id": 77,
    }
