"""The outcomes and usage tabs of ``/stats`` and switching between tabs in one card."""

# ruff: noqa: RUF001

import re
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest

from vuzol.config.models import TopicKind
from vuzol.telegram import limit_stats
from vuzol.telegram.adapter import _done_answer, control_update
from vuzol.telegram.controls import TelegramControlService
from vuzol.telegram.delivery import DeliveryAction, _prepare_project_model_message
from vuzol.telegram.domain import ControlUpdate, IngressStatus
from vuzol.telegram.formatting import fit_lines
from vuzol.telegram.limit_stats import stats_buttons
from vuzol.telegram.outcome_stats import OutcomeCount, OutcomeData, format_outcomes_html
from vuzol.telegram.usage_stats import UsageGroup, format_usage_html, summarize

from .test_limit_stats import _runtime, _Uow

LIMIT = 4000


@pytest.fixture
def uow(monkeypatch: pytest.MonkeyPatch) -> _Uow:
    fake = _Uow()
    monkeypatch.setattr("vuzol.telegram.limit_stats.UnitOfWork", lambda _factory: fake)
    return fake


def _press(data: str, *, thread_id: int | None = 5) -> ControlUpdate | None:
    message = SimpleNamespace(
        chat=SimpleNamespace(id=-100), message_thread_id=thread_id, message_id=77
    )
    update = SimpleNamespace(
        update_id=13,
        callback_query=SimpleNamespace(id="cb", data=data, message=message),
        effective_user=SimpleNamespace(id=42),
    )
    parsed = control_update(update, "main")  # type: ignore[arg-type]
    assert parsed is None or isinstance(parsed, ControlUpdate)
    return parsed


def _balanced(html: str) -> bool:
    return all(html.count(f"<{tag}>") == html.count(f"</{tag}>") for tag in ("b", "i", "code"))


@pytest.mark.parametrize("tab", ["limits", "outcomes", "usage"])
def test_buttons_mark_the_open_tab_and_refresh_it(tab: str) -> None:
    tabs, actions = stats_buttons(tab)
    assert [data for label, data in tabs if label.startswith("• ")] == [f"v3:st:t:{tab}"]
    assert actions == (("🔄 Обновить", f"v3:st:t:{tab}"), ("❌", "v3:st:close"))
    for _label, data in (*tabs, *actions):
        assert len(data.encode()) <= 64
        assert _press(data) is not None


@pytest.mark.parametrize("data", ["v3:st:t:other", "v3:st:t", "v3:st:t:usage:x", "v3:st:x"])
def test_malformed_tab_callbacks_are_refused(data: str) -> None:
    assert _press(data) is None


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("tab", "title"),
    [
        ("limits", "Расход недельных лимитов"),
        ("outcomes", "Эффективность целей и задач"),
        ("usage", "Кэш и расход"),
    ],
)
async def test_tab_press_edits_the_same_card(
    uow: _Uow, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, tab: str, title: str
) -> None:
    monkeypatch.setattr(limit_stats, "load_subscription_limits", AsyncMock(return_value=()))
    monkeypatch.setattr(limit_stats, "load_outcomes", AsyncMock(return_value=OutcomeData()))
    monkeypatch.setattr(limit_stats, "load_usage", AsyncMock(return_value=[]))
    press = _press(f"v3:st:t:{tab}")
    assert press is not None and press.stats_tab == tab
    service = TelegramControlService(_runtime(TopicKind.TASK_DASHBOARD, tmp_path), MagicMock())

    result = await service.accept(press)

    assert result.status is IngressStatus.HANDLED
    assert _done_answer(press)
    (card,) = uow.enqueued()
    assert title in card["payload"]["html"]
    assert card["payload"]["callback_buttons"] == stats_buttons(tab)
    prepared = _prepare_project_model_message(MagicMock(payload=card["payload"]))
    assert (prepared.action, prepared.message_id) == (DeliveryAction.EDIT_MESSAGE, 77)


@pytest.mark.anyio
async def test_tab_press_is_refused_outside_the_dashboard_and_ignored_twice(
    uow: _Uow, tmp_path: Path
) -> None:
    press = _press("v3:st:t:usage")
    assert press is not None
    outside = TelegramControlService(_runtime(TopicKind.PROJECT, tmp_path), MagicMock())
    assert (await outside.accept(press)).status is IngressStatus.REJECTED
    dashboard = TelegramControlService(_runtime(TopicKind.TASK_DASHBOARD, tmp_path), MagicMock())
    incomplete = press.model_copy(update={"stats_tab": None})
    assert (await dashboard.accept(incomplete)).status is IngressStatus.REJECTED
    uow.inbox.receive_once.return_value = (uow.inbox.receive_once.return_value[0], False)
    assert (await dashboard.accept(press)).status is IngressStatus.DUPLICATE
    uow.outbox.enqueue.assert_not_awaited()


# Outcomes


def test_outcomes_without_rows_say_so_for_both_windows() -> None:
    html = format_outcomes_html(OutcomeData(), limit=LIMIT)
    assert html.count("Нет данных за период") == 2
    assert "Активные проекты" not in html and "Что держит" not in html


def test_outcomes_count_windows_reasons_and_projects() -> None:
    data = OutcomeData(
        goals=[
            OutcomeCount("site", "completed", 3, 6),
            OutcomeCount("site", "waiting", 1, 1),
            OutcomeCount("bot", "parked", 0, 2),
            OutcomeCount("bot", "cancelled", 0, 1),
        ],
        tasks=[
            OutcomeCount("site", "completed", 8, 20),
            OutcomeCount("site", "failed", 1, 2),
            OutcomeCount("bot", "blocked", 1, 1),
            OutcomeCount(None, "cancelled", 1, 1),
            OutcomeCount("bot", "executing", 1, 1),
        ],
        goal_reasons=[
            ("waiting", "plan_approval", 2),
            ("waiting", "quota_exhausted", 1),
            ("parked", None, 2),
            ("waiting", "new<code>", 1),
        ],
        task_failures=[("timeout", 2), (None, 1), ("strange_code", 1)],
        project_names={"site": "Сайт <1>"},
    )
    html = format_outcomes_html(data, limit=LIMIT)
    week, month = html.split("<b>30 дней</b>")
    assert "Цели: завершено 3 из 4 (75%)" in week
    assert "Задачи: успешно 8 из 12 (67%)" in week
    assert "с ошибкой 2 · отменено 1 · не закончено 1" in week
    assert "Цели: завершено 6 из 10 (60%)" in month
    assert "на паузе и отложено 2 · отменено 1" in month
    assert "• ждёт одобрения плана: 2" in html
    assert "• закончилась квота модели, задача стоит: 1" in html
    assert "• отложена: 2" in html and "new&lt;code&gt;: 1" in html
    assert "• превышено время: 2" in html and "• strange_code: 1" in html
    projects = html.split("Активные проекты")[1]
    assert "• Сайт &lt;1&gt;: цели 3/4, задачи 8/9" in projects
    assert "• bot: цели 0/0, задачи 0/2" in projects
    assert "• без проекта: цели 0/0, задачи 0/1" in projects
    assert projects.index("Сайт") < projects.index("bot")
    assert _balanced(html)


def test_outcomes_list_only_the_top_projects() -> None:
    data = OutcomeData(tasks=[OutcomeCount(f"p{n}", "completed", n, n) for n in range(1, 10)])
    projects = format_outcomes_html(data, limit=LIMIT).split("Активные проекты")[1]
    assert re.findall(r"• (p\d)", projects) == ["p9", "p8", "p7", "p6", "p5"]


# Usage


def _group(provider: str = "claude", **changes: Any) -> UsageGroup:
    fields: dict[str, Any] = {
        "provider": provider,
        "profile_id": f"{provider}-a",
        "purpose": "coding",
        "outcome": "succeeded",
        "calls": 1,
    }
    return UsageGroup(**(fields | changes))


def test_cache_hit_follows_each_provider_accounting() -> None:
    claude = _group(input_tokens=164_000, cached_tokens=4_000_000)
    api = _group("openai-compatible", input_tokens=1518, cached_tokens=1024)
    assert summarize([claude]).cache_hit_percent == pytest.approx(96.06, abs=0.01)
    assert summarize([api]).cache_hit_percent == pytest.approx(67.46, abs=0.01)
    both = summarize([claude, api])
    assert both.input_tokens == 4_164_000 + 1518
    broken = _group("codex", input_tokens=1, cached_tokens=50)
    assert summarize([broken]).cache_hit_percent == 100


def test_cache_writes_lower_the_claude_hit_rate() -> None:
    lead = _group(input_tokens=2, cached_tokens=17_484, cache_creation_input_tokens=30_000)
    total = summarize([lead])
    assert total.input_tokens == 47_486
    assert total.cache_hit_percent == pytest.approx(100 * 17_484 / 47_486)
    assert "вход 47.5K (из кэша 17.5K)" in format_usage_html([lead], limit=LIMIT)


def test_unknown_usage_is_neither_a_miss_nor_tokens() -> None:
    silent = _group("codex", input_tokens=1000, cache_reported=False)
    assert summarize([silent]).cache_hit_percent is None
    cached = _group("codex", input_tokens=1000, cached_tokens=500)
    estimate = _group(
        outcome="timeout",
        input_tokens=90_000,
        cost=Decimal("2"),
        cost_known=False,
        measured=False,
        cache_reported=False,
    )
    total = summarize([silent, cached, estimate])
    assert total.cache_hit_percent == 50
    assert total.input_tokens == 2000
    assert (total.cost, total.estimated_cost) == (Decimal(0), Decimal(2))


def test_error_rate_leaves_out_cancelled_calls() -> None:
    total = summarize(
        [
            _group(calls=6),
            _group(calls=2, outcome="cancelled"),
            _group(calls=1, outcome="timeout"),
            _group(calls=1, outcome="failed"),
        ]
    )
    assert (total.calls, total.errors, total.error_percent) == (10, 2, 20)
    assert summarize([]).error_percent == 0


def test_usage_shows_summary_roles_and_top_profiles() -> None:
    html = format_usage_html(
        [
            _group(
                calls=10,
                input_tokens=100_000,
                cached_tokens=900_000,
                output_tokens=1_500,
                cost=Decimal("3.5"),
            ),
            _group(
                "openai-compatible",
                purpose="inbox",
                calls=4,
                input_tokens=1000,
                cached_tokens=250,
                cost=Decimal("0.004"),
            ),
            _group("codex", purpose="project_goal_review", outcome="timeout", cost=Decimal(1)),
            _group("codex", purpose=None, cost_known=False, cost=Decimal("0.5")),
            _group("codex", purpose="odd<purpose>"),
        ],
        limit=LIMIT,
    )
    assert "Вызовов: <b>17</b> · ошибки 1 (5.9%)" in html
    assert "вход 1.0M (из кэша 900.2K) · выход 1.5K" in html
    assert "Расход: <b>$4.50</b> · CLI по подписке $4.50 (условно) · API &lt;$0.01" in html
    assert "Ещё ≈$0.50" in html
    assert "• Кодинг: 10 · кэш 90% · ошибки 0 · $3.50" in html
    assert "• Инбокс: 4 · кэш 25% · ошибки 0 · &lt;$0.01" in html
    assert "• Проверка цели: 1 · кэш н/д · ошибки 1 · $1.00" in html
    assert "• Без роли: 1 · кэш н/д · ошибки 0 · ≈$0.50" in html
    assert "odd&lt;purpose&gt;" in html
    profiles = html.split("<b>Профили</b>")[1]
    assert profiles.index("claude-a") < profiles.index("codex-a")
    assert _balanced(html)


def test_usage_without_calls_says_so() -> None:
    assert "Нет данных за период" in format_usage_html([], limit=LIMIT)


# Length


def test_every_tab_fits_one_message_whatever_the_data() -> None:
    long = "&" * 100
    usage = [_group(purpose=f"{long}{n}", profile_id=f"{long}{n}") for n in range(200)]
    outcomes = OutcomeData(
        goals=[OutcomeCount(f"p{n}", "waiting", 1, 1) for n in range(200)],
        goal_reasons=[("waiting", f"{long}{n}", 1) for n in range(200)],
        task_failures=[(f"{long}{n}", 1) for n in range(200)],
        project_names={f"p{n}": long * 3 for n in range(200)},
    )
    for html in (
        format_usage_html(usage, limit=LIMIT),
        format_outcomes_html(outcomes, limit=LIMIT),
    ):
        assert len(html) <= LIMIT
        assert "не поместилось строк" in html
        assert _balanced(html)


def test_fit_lines_keeps_whole_lines_and_is_stable() -> None:
    lines = [f"line {n}" for n in range(100)]
    assert fit_lines(lines[:3], limit=100) == "line 0\nline 1\nline 2"
    cut = fit_lines(lines, limit=100)
    assert len(cut) <= 100 and cut == fit_lines(lines, limit=100)
    kept = cut.count("line")
    assert cut.endswith(f"не поместилось строк: {100 - kept}")
