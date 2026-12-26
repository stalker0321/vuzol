"""The usage tab of ``/stats``: calls, prompt cache, errors and recorded cost."""

# ruff: noqa: RUF001

from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from decimal import Decimal

from sqlalchemy import func, literal_column, or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from vuzol.config.models import SUPPORTED_CLI_PROVIDERS
from vuzol.providers.token_usage import total_input_tokens
from vuzol.storage.models import UsageRecord
from vuzol.telegram.formatting import fit_lines
from vuzol.telegram.projections import telegram_html

_HEADER = "⚡ <b>Кэш и расход за 7 дней</b>"
_WINDOW = timedelta(days=7)
_TOP_PROFILES = 7
# Neither is a failure: the owner stopped the call, or it never left this machine.
_NOT_ERRORS = frozenset({"succeeded", "cancelled"})
_NOT_SENT = "not_sent"
_PURPOSES = {
    "project_lead": "Лид",
    "coding": "Кодинг",
    "planning": "Планирование",
    "review": "Ревью",
    "project_goal_review": "Проверка цели",
    "assistant_turn": "Ассистент",
    "assistant_research": "Ассистент: поиск",
    "assistant_mail": "Почта и сводка",
    "inbox": "Инбокс",
    "monitor_classification": "Монитор",
    "lead_dreaming": "Память",
    "lead_retrospective": "Ретроспективы",
    "lead_research_job": "Исследования лида",
    "research": "Исследования",
    "intake": "Разбор запросов",
    "setup": "Настройка окружения",
    "scout": "Разведка",
    "mcp_scout": "Разведка",
}


@dataclass(frozen=True, slots=True)
class UsageGroup:
    """Calls alike in everything the tab distinguishes, summed by the database."""

    provider: str
    profile_id: str
    purpose: str | None
    outcome: str
    calls: int
    input_tokens: int = 0
    cached_tokens: int = 0
    cache_creation_input_tokens: int = 0
    output_tokens: int = 0
    cost: Decimal = Decimal(0)
    # False: the cost is the reservation's conservative floor, not a measured price.
    cost_known: bool = True
    # False: no usage arrived, and the token counts are the reservation's estimate.
    measured: bool = True
    # False: the provider said nothing about its cache, which is not a cache miss.
    cache_reported: bool = True


async def load_usage(session: AsyncSession, *, now: datetime) -> list[UsageGroup]:
    """Group the last seven days of provider calls."""
    # A literal: two bound zeros would make SELECT and GROUP BY different expressions.
    measured = or_(UsageRecord.cost_known, UsageRecord.duration_ms > literal_column("0"))
    keys = (
        UsageRecord.provider,
        UsageRecord.profile_id,
        UsageRecord.purpose,
        UsageRecord.outcome,
        UsageRecord.cost_known,
        measured,
        or_(
            UsageRecord.cached_tokens.is_not(None),
            UsageRecord.cache_creation_input_tokens.is_not(None),
        ),
    )
    rows = await session.execute(
        select(
            *keys,
            func.count(),
            func.coalesce(func.sum(UsageRecord.input_tokens), 0),
            func.coalesce(func.sum(UsageRecord.cached_tokens), 0),
            func.coalesce(func.sum(UsageRecord.cache_creation_input_tokens), 0),
            func.coalesce(func.sum(UsageRecord.output_tokens), 0),
            func.coalesce(func.sum(UsageRecord.cost_units), 0),
        )
        .where(
            UsageRecord.created_at >= now - _WINDOW,
            func.coalesce(UsageRecord.purpose, "") != "probe",
            UsageRecord.outcome != _NOT_SENT,
        )
        .group_by(*keys)
    )
    return [
        UsageGroup(
            provider=row[0],
            profile_id=row[1],
            purpose=row[2],
            outcome=row[3],
            cost_known=bool(row[4]),
            measured=bool(row[5]),
            cache_reported=bool(row[6]),
            calls=int(row[7]),
            input_tokens=int(row[8]),
            cached_tokens=int(row[9]),
            cache_creation_input_tokens=int(row[10]),
            output_tokens=int(row[11]),
            cost=Decimal(row[12]),
        )
        for row in rows
    ]


@dataclass(slots=True)
class UsageTotal:
    """Running sums over some of the groups."""

    calls: int = 0
    errors: int = 0
    input_tokens: int = 0
    cached_tokens: int = 0
    output_tokens: int = 0
    cost: Decimal = Decimal(0)
    cli_cost: Decimal = Decimal(0)
    estimated_cost: Decimal = Decimal(0)
    # Prompt tokens of the calls whose provider reports its cache.
    cacheable_tokens: int = 0

    def add(self, group: UsageGroup) -> None:
        """Count one group of calls."""
        self.calls += group.calls
        if group.outcome not in _NOT_ERRORS:
            self.errors += group.calls
        if group.cost_known:
            self.cost += group.cost
            if group.provider in SUPPORTED_CLI_PROVIDERS:
                self.cli_cost += group.cost
        else:
            self.estimated_cost += group.cost
        if not group.measured:
            return
        prompt = total_input_tokens(
            group.provider,
            group.input_tokens,
            group.cached_tokens,
            group.cache_creation_input_tokens,
        )
        self.input_tokens += prompt
        self.cached_tokens += group.cached_tokens
        self.output_tokens += group.output_tokens
        if group.cache_reported:
            self.cacheable_tokens += prompt

    @property
    def cache_hit_percent(self) -> float | None:
        """Share of the prompt read from the cache; ``None`` when no call reported it."""
        if not self.cacheable_tokens:
            return None
        return 100 * self.cached_tokens / self.cacheable_tokens

    @property
    def error_percent(self) -> float:
        """Share of calls that ended without a usable answer."""
        return 100 * self.errors / self.calls if self.calls else 0.0


def summarize(groups: Iterable[UsageGroup]) -> UsageTotal:
    """Sum the groups up."""
    total = UsageTotal()
    for group in groups:
        total.add(group)
    return total


def _tokens(value: int) -> str:
    # 999 950 would round up to "1000.0K".
    if value >= 999_950:
        return f"{value / 1_000_000:.1f}M"
    return f"{value / 1_000:.1f}K" if value >= 1_000 else str(value)


def _percent(value: float) -> str:
    return f"{value:.1f}".removesuffix(".0") + "%"


def _cost(value: Decimal) -> str:
    return "&lt;$0.01" if 0 < value < Decimal("0.01") else f"${value:.2f}"


def _line(name: str, total: UsageTotal) -> str:
    hit = total.cache_hit_percent
    cache = "н/д" if hit is None else _percent(hit)
    # An unpriced call must not look free.
    cost = "≈" + _cost(total.estimated_cost) if not total.cost and total.estimated_cost else ""
    return (
        f"• {name}: {total.calls} · кэш {cache} · ошибки {total.errors}"
        f" · {cost or _cost(total.cost)}"
    )


def _ranked(totals: dict[str, UsageTotal]) -> list[tuple[str, UsageTotal]]:
    return sorted(totals.items(), key=lambda item: (-item[1].cost, -item[1].calls, item[0]))


def format_usage_html(groups: Sequence[UsageGroup], *, limit: int) -> str:
    """Render the tab within ``limit`` characters."""
    total = summarize(groups)
    if not total.calls:
        return f"{_HEADER}\n\nНет данных за период"
    roles: dict[str, UsageTotal] = {}
    profiles: dict[str, UsageTotal] = {}
    for group in groups:
        role = _PURPOSES.get(group.purpose or "", group.purpose or "Без роли")
        roles.setdefault(role, UsageTotal()).add(group)
        profiles.setdefault(group.profile_id, UsageTotal()).add(group)
    hit = total.cache_hit_percent
    lines = [
        _HEADER,
        "",
        f"Вызовов: <b>{total.calls}</b> · ошибки {total.errors} ({_percent(total.error_percent)})",
        f"Попадание в кэш: <b>{'н/д' if hit is None else _percent(hit)}</b>",
        f"Токены: вход {_tokens(total.input_tokens)} (из кэша {_tokens(total.cached_tokens)})"
        f" · выход {_tokens(total.output_tokens)}",
        f"Расход: <b>{_cost(total.cost)}</b> · CLI по подписке {_cost(total.cli_cost)} (условно)"
        f" · API {_cost(total.cost - total.cli_cost)}",
    ]
    if total.estimated_cost:
        lines.append(f"Ещё ≈{_cost(total.estimated_cost)}: оценка вызовов без точной цены")
    lines += ["", "<b>По ролям</b>"]
    lines += [_line(telegram_html(name), item) for name, item in _ranked(roles)]
    lines += ["", "<b>Профили</b>"]
    lines += [
        _line(f"<code>{telegram_html(name)}</code>", item)
        for name, item in _ranked(profiles)[:_TOP_PROFILES]
    ]
    return fit_lines(lines, limit=limit)
