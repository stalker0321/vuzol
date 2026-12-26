"""The outcomes tab of ``/stats``: how goals and tasks end, and what holds them up."""

# ruff: noqa: RUF001

from collections import Counter
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timedelta

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from vuzol.leadership.persistence import ManagedGoal
from vuzol.storage.models import Run, Task
from vuzol.storage.types import TaskStatus
from vuzol.telegram.attention import ATTENTION_REASONS
from vuzol.telegram.formatting import fit_lines
from vuzol.telegram.projections import telegram_html

NO_DATA = "Нет данных за период"
_HEADER = "🎯 <b>Эффективность целей и задач</b>\n<i>(по созданным за период)</i>"
_WEEK = timedelta(days=7)
_MONTH = timedelta(days=30)
_TOP_REASONS = 5
_TOP_PROJECTS = 5
_FAILED = (TaskStatus.FAILED, TaskStatus.BLOCKED, TaskStatus.ROLLED_BACK)
_HELD = ("waiting", "paused", "parked")

# Reasons the attention cards do not word, or word as a full sentence about something else.
_GOAL_REASONS = {
    "plan_approval": "ждёт одобрения плана",
    "owner": "ждёт ответа владельца",
    "wait_for": "ждёт окончания задачи",
    "planner_quota": "ждёт квоты планировщика",
    "paused_by_owner": "пауза по решению владельца",
    "model_idle": "лид не выбрал следующий шаг",
    "goal_stalled": "цель стоит без движения",
    "continuation_without_progress": "ходы без результата",
    "repeated_block": "пункт дважды встал по одной причине",
}
_HELD_WITHOUT_REASON = {
    "waiting": "ожидание без указанной причины",
    "paused": "на паузе",
    "parked": "отложена",
}
_TASK_FAILURES = {
    "authentication": "нет доступа к модели",
    "quota_exhausted": "закончилась квота модели",
    "rate_limited": "лимит запросов модели",
    "timeout": "превышено время",
    "provider_unavailable": "модель недоступна",
    "invalid_structured_output": "непригодный ответ модели",
    "context_too_large": "не поместилось в контекст",
    "unsupported_capability": "модель не умеет нужное",
    "permanent_request": "модель отклонила запрос",
    "provider_attempts_exhausted": "исчерпаны попытки модели",
    "provider_execution_unexpected": "сбой вызова модели",
    "validation_failed": "не прошли проверки",
    "reviewer_output_invalid": "непригодный ответ ревьювера",
    "budget_exhausted": "исчерпан лимит задачи",
    "goal_budget_exhausted": "исчерпан лимит цели",
    "money_cap_reached": "достигнут лимит расходов",
    "environment_setup_required": "нужна настройка окружения",
    "executor_blocked": "исполнитель не смог выполнить",
    "executor_route_unavailable": "нет доступного исполнителя",
    "project_pin_unresolved": "выбранная модель недоступна",
    "worker_access_unavailable": "нет доступа к рабочей копии",
    "lease_lost": "потеряна аренда шага",
    "handler_exception": "внутренняя ошибка",
    "unknown": "неизвестная ошибка",
}


@dataclass(frozen=True, slots=True)
class OutcomeCount:
    """Goals or tasks of one project in one state, created within each window."""

    project_id: str | None
    state: str
    week: int
    month: int


@dataclass(frozen=True, slots=True)
class OutcomeData:
    """Everything the tab shows, already grouped by the database."""

    goals: Sequence[OutcomeCount] = ()
    tasks: Sequence[OutcomeCount] = ()
    goal_reasons: Sequence[tuple[str, str | None, int]] = ()
    task_failures: Sequence[tuple[str | None, int]] = ()
    project_names: Mapping[str, str] = field(default_factory=dict)


async def load_outcomes(
    session: AsyncSession, *, project_names: Mapping[str, str], now: datetime
) -> OutcomeData:
    """Count goals and tasks of the last 30 and 7 days."""
    week, month = now - _WEEK, now - _MONTH
    goals = await session.execute(
        select(
            ManagedGoal.project_id,
            ManagedGoal.lifecycle,
            func.count().filter(ManagedGoal.created_at >= week),
            func.count(),
        )
        .where(ManagedGoal.created_at >= month)
        .group_by(ManagedGoal.project_id, ManagedGoal.lifecycle)
    )
    tasks = await session.execute(
        select(
            Task.project_id,
            Task.status,
            func.count().filter(Task.created_at >= week),
            func.count(),
        )
        .where(Task.created_at >= month)
        .group_by(Task.project_id, Task.status)
    )
    # A finished goal has no reason any more: this is what holds goals up right now.
    goal_reasons = await session.execute(
        select(ManagedGoal.lifecycle, ManagedGoal.waiting_reason, func.count())
        .where(ManagedGoal.created_at >= month, ManagedGoal.lifecycle.in_(_HELD))
        .group_by(ManagedGoal.lifecycle, ManagedGoal.waiting_reason)
    )
    last_run = (
        select(Run.task_id, Run.failure_category)
        .join(Task, Task.id == Run.task_id)
        .where(Task.created_at >= month, Task.status.in_(_FAILED))
        .distinct(Run.task_id)
        .order_by(Run.task_id, Run.created_at.desc(), Run.id.desc())
        .subquery()
    )
    task_failures = await session.execute(
        select(last_run.c.failure_category, func.count()).group_by(last_run.c.failure_category)
    )
    return OutcomeData(
        goals=[OutcomeCount(p, str(s), int(w), int(m)) for p, s, w, m in goals],
        tasks=[OutcomeCount(p, TaskStatus(s).value, int(w), int(m)) for p, s, w, m in tasks],
        goal_reasons=[(str(state), reason, int(n)) for state, reason, n in goal_reasons],
        task_failures=[(category, int(n)) for category, n in task_failures],
        project_names=project_names,
    )


def _percent(part: int, whole: int) -> str:
    return f"{round(100 * part / whole)}%"


def _states(counts: Sequence[OutcomeCount], *, weekly: bool) -> Counter[str]:
    states: Counter[str] = Counter()
    for item in counts:
        states[item.state] += item.week if weekly else item.month
    return states


def _window_lines(title: str, data: OutcomeData, *, weekly: bool) -> list[str]:
    lines = ["", f"<b>{title}</b>"]
    goals, tasks = _states(data.goals, weekly=weekly), _states(data.tasks, weekly=weekly)
    total_goals, total_tasks = goals.total(), tasks.total()
    if not total_goals and not total_tasks:
        return [*lines, NO_DATA]
    if total_goals:
        done = goals["completed"]
        lines += [
            f"Цели: завершено {done} из {total_goals} ({_percent(done, total_goals)})",
            f"  в работе и ожидании {goals['draft'] + goals['active'] + goals['waiting']}"
            f" · на паузе и отложено {goals['paused'] + goals['parked']}"
            f" · отменено {goals['cancelled']}",
        ]
    else:
        lines.append("Цели: 0")
    if total_tasks:
        done = tasks[TaskStatus.COMPLETED.value]
        failed = sum(tasks[status.value] for status in _FAILED)
        cancelled = tasks[TaskStatus.CANCELLED.value]
        lines += [
            f"Задачи: успешно {done} из {total_tasks} ({_percent(done, total_tasks)})",
            f"  с ошибкой {failed} · отменено {cancelled}"
            f" · не закончено {total_tasks - done - failed - cancelled}",
        ]
    else:
        lines.append("Задачи: 0")
    return lines


def _goal_reason(state: str, reason: str | None) -> str:
    if reason is None:
        return _HELD_WITHOUT_REASON.get(state, state)
    if reason in _GOAL_REASONS:
        return _GOAL_REASONS[reason]
    if reason in ATTENTION_REASONS:
        sentence = ATTENTION_REASONS[reason][1].rstrip(".")
        return sentence[:1].lower() + sentence[1:]
    return reason


def _reason_lines(title: str, reasons: Counter[str]) -> list[str]:
    if not reasons:
        return []
    # Equal counts are ordered by name, so a refresh does not shuffle the list.
    top = sorted(reasons.items(), key=lambda item: (-item[1], item[0]))[:_TOP_REASONS]
    return ["", f"<b>{title}</b>", *(f"• {telegram_html(name)}: {n}" for name, n in top)]


def _project_lines(data: OutcomeData) -> list[str]:
    projects: dict[str | None, list[int]] = {}
    for offset, counts, done in (
        (0, data.goals, "completed"),
        (2, data.tasks, TaskStatus.COMPLETED.value),
    ):
        for item in counts:
            if not item.week:
                continue
            row = projects.setdefault(item.project_id, [0, 0, 0, 0])
            row[offset] += item.week
            if item.state == done:
                row[offset + 1] += item.week
    if not projects:
        return []
    top = sorted(projects.items(), key=lambda item: (-item[1][0] - item[1][2], item[0] or ""))
    lines = ["", "<b>Активные проекты за 7 дней</b> <i>(успешно / всего)</i>"]
    for project_id, (goals, goals_done, tasks, tasks_done) in top[:_TOP_PROJECTS]:
        name = (
            "без проекта"
            if project_id is None
            else data.project_names.get(project_id) or project_id
        )
        lines.append(
            f"• {telegram_html(name)}: цели {goals_done}/{goals}, задачи {tasks_done}/{tasks}"
        )
    return lines


def format_outcomes_html(data: OutcomeData, *, limit: int) -> str:
    """Render the tab within ``limit`` characters."""
    goal_reasons: Counter[str] = Counter()
    for state, reason, count in data.goal_reasons:
        goal_reasons[_goal_reason(state, reason)] += count
    failures: Counter[str] = Counter()
    for category, count in data.task_failures:
        code = category or "unknown"
        failures[_TASK_FAILURES.get(code, code)] += count
    return fit_lines(
        [
            _HEADER,
            *_window_lines("7 дней", data, weekly=True),
            *_window_lines("30 дней", data, weekly=False),
            *_reason_lines("Что держит цели (30 дней)", goal_reasons),
            *_reason_lines("Почему падали задачи (30 дней)", failures),
            *_project_lines(data),
        ],
        limit=limit,
    )
