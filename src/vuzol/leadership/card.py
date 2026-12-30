"""Readable project-lead projection. The criterion id is never presented as proof."""
# ruff: noqa: RUF001

from __future__ import annotations

import re
from collections.abc import Mapping
from datetime import UTC, datetime
from string import punctuation
from typing import cast

from vuzol.leadership.text import owner_sentence, owner_text, short_owner_text
from vuzol.leadership.work_kind import LABELS, parse_work_kind
from vuzol.storage.types import WorkKind

_DONE_LINES = 3
# Behind the current step: done, or skipped at the owner's word.
_SETTLED = frozenset({"completed", "cancelled"})
_ESCAPES = str.maketrans({character: "\\" + character for character in punctuation})
_REASONS = {
    "owner": "Нужно твоё решение, чтобы продолжить.",
    "evidence_not_recorded": (
        "Нужно твоё решение: автоматическая проверка не подтвердила результат."
    ),
    "owner_pause": "Ты поставил работу на паузу.",
    "lead_pause": "Руководитель поставил работу на паузу и ждёт твоего решения.",
    "delegation_revoked": "Разрешение руководителю отозвано.",
    "feature_disabled": "Руководитель отключён в настройках.",
    "work_package_limit_reached": "Достигнут заданный тобой лимит пакетов работы.",
    "work_item_limit_reached": "Предложенный пакет превышает заданный тобой лимит задач.",
    "repeat_without_new_evidence": "Повторный план не добавляет новых доказательств результата.",
    "continuation_without_progress": "Несколько ходов подряд не дали нового результата.",
    "repeated_block": "Один и тот же пункт снова остановился по той же причине, повторов не будет.",
    "planner_quota": "У планировщика закончился лимит: план соберётся сам, когда квота обновится.",
    "goal_stalled": "Цель стояла без движения, и разбуженный руководитель снова встал.",
    "model_idle": "Руководитель не выбрал следующий шаг.",
    "lead_inference_reconciliation": (
        "Прошлый запрос к модели прервался (например, при перезапуске службы) — "
        "повтор не запускался."
    ),
    "lead_budget_exceeded": "Лимит расходов не позволяет сделать следующий вызов модели.",
    "lead_context_limit": "Материалы не помещаются в доступный контекст руководителя.",
    "goal_review_context_limit": "Материалы не помещаются в доступный контекст проверки.",
    "lead_model_unconfigured": "Модель руководителя не подключена.",
    "lead_profile_unselected": "Нужно подключить доступную модель руководителя.",
    "lead_model_unavailable": "Модель руководителя: провайдер недоступен.",
    "lead_response_invalid": "Модель руководителя: ответ не удалось разобрать.",
    "goal_review_invalid": "Проверка цели: ответ не удалось разобрать.",
    "goal_review_unavailable": "Проверка цели: провайдер недоступен.",
    "rework_pending": "Доработка ещё не сделана: результат тот же, что ты просил доработать.",
}
_ERROR_REASONS = {
    "lead_model_unavailable",
    "lead_response_invalid",
    "goal_review_invalid",
    "goal_review_unavailable",
}
_MODEL_PARTS = {
    "lead_model_unavailable": ("Модель руководителя", "provider_unavailable"),
    "lead_response_invalid": ("Модель руководителя", "invalid_structured_output"),
    "lead_model_unconfigured": ("Модель руководителя", "profile_unselected"),
    "lead_profile_unselected": ("Модель руководителя", "profile_unselected"),
    "lead_budget_exceeded": ("Модель руководителя", "budget_exceeded"),
    "lead_context_limit": ("Модель руководителя", "context_limit"),
    "goal_review_unavailable": ("Проверка цели", "provider_unavailable"),
    "goal_review_invalid": ("Проверка цели", "invalid_structured_output"),
    "goal_review_context_limit": ("Проверка цели", "context_limit"),
}
_MODEL_REASONS = {
    "provider_unavailable": "провайдер недоступен",
    "unavailable": "провайдер недоступен",
    "rate_limited": "лимит запросов",
    "timeout": "таймаут",
    "invalid_structured_output": "ответ не удалось разобрать",
    "invalid_output": "ответ не удалось разобрать",
    "output_truncated": "ответ обрезан",
    "authentication": "нет доступа к модели",
    "permanent_request": "модель отклонила запрос",
    "quota_exhausted": "исчерпан лимит использования модели",
    "budget_exceeded": "достигнут лимит расходов или одновременных запросов",
    "profile_unselected": "модель не подключена",
    "context_limit": "слишком много материалов для одного запроса",
    "head_changed": "исходный код изменился во время подготовки плана",
    "scope_changed": "цель изменилась во время подготовки плана",
    "revision_changed": "план изменился во время подготовки",
}


def _parse_retry_at(value: datetime | str | None) -> datetime | None:
    if isinstance(value, datetime):
        return value if value.tzinfo is not None else value.replace(tzinfo=UTC)
    if isinstance(value, str) and value.strip():
        try:
            parsed = datetime.fromisoformat(value)
        except ValueError:
            return None
        return parsed if parsed.tzinfo is not None else parsed.replace(tzinfo=UTC)
    return None


def model_failure_text(
    reason: str,
    *,
    category: str | None = None,
    retries: int = 0,
    profile_id: str | None = None,
    tried_profiles: tuple[str, ...] | list[str] = (),
    retry_at: datetime | str | None = None,
) -> str | None:
    part = _MODEL_PARTS.get(reason)
    if part is None and reason.startswith("planner_"):
        part = ("Планировщик", reason.removeprefix("planner_"))
    if part is None:
        return None
    name, default_category = part
    detail = _MODEL_REASONS.get(category or default_category, "не удалось получить ответ")
    subject = f"{name} ({profile_id})" if profile_id else name
    pieces = [f"{subject}: {detail}."]
    if len(tried_profiles) > 1:
        pieces.append(f"Запасные тоже не сработали: {', '.join(tried_profiles[1:])}.")
    if retries:
        pieces.append(f"Повторил {retries} {'раз' if retries == 1 else 'раза'}.")
    reset_moment = _parse_retry_at(retry_at)
    if reset_moment is not None:
        from vuzol.leadership.quota_wait import owner_time

        pieces.append(f"Сброс лимита {owner_time(reset_moment, datetime.now(UTC))}.")
    pieces.append("Напиши «продолжай», чтобы попробовать снова.")
    return " ".join(pieces)


def literal_markdown(value: object) -> str:
    """System layout is Markdown; all goal/model/owner text remains literal data."""
    return str(value).translate(_ESCAPES)


def _literal_block(value: object) -> str:
    """Keep source indentation/blank lines; embedded fences cannot escape the block."""
    text = str(value)
    fence = "`" * max(3, max((len(run) for run in re.findall(r"`+", text)), default=0) + 1)
    return f"{fence}\n{text}\n{fence}"


def _preview(value: object, limit: int = 110) -> str:
    return literal_markdown(short_owner_text(value, limit))


def reason_text(reason: object) -> str:
    return _REASONS.get(str(reason), "Руководитель остановился: следующее действие не прошло.")


def open_question(condition: object) -> str | None:
    """The owner's pending question, when this wait is actually an owner wait."""

    if not isinstance(condition, dict) or condition.get("kind") != "owner":
        return None
    question = condition.get("question")
    if not isinstance(question, str) or not question.strip():
        return None
    return question.strip()


def owner_answer_text(constraints: object) -> str | None:
    """The answer bound to an owner question, when one has been accepted."""

    if not isinstance(constraints, dict):
        return None
    raw = constraints.get("owner_answer")
    if not isinstance(raw, dict) or raw.get("superseded"):
        return None
    answer = raw.get("answer")
    if not isinstance(answer, str) or not answer.strip():
        return None
    return answer.strip()


def render_goal_card(view: Mapping[str, object]) -> str:
    """One live status: current work and the owner's next action."""
    lifecycle, reason = view.get("lifecycle"), view.get("waiting_reason")
    if lifecycle == "parked":
        heading = "🅿️ **ОТЛОЖЕНА · Руководитель**"
        now = "Цель отложена: план и результаты сохранены, в проекте можно вести другую цель."
        action = "Чтобы вернуться к ней, нажми «▶️ Вернуться»."
    elif lifecycle == "paused":
        heading = "⏸ **НА ПАУЗЕ · Руководитель**"
        now = reason_text(reason or "owner_pause")
        action = "Когда будешь готов, разреши продолжить работу."
    elif lifecycle == "cancelled":
        heading = "⏹ **ОТМЕНЕНО · Руководитель**"
        now = {
            "closed_for_new_task": "Цель закрыта для новой задачи. Принятая работа идёт в main.",
            "closed_by_owner": "Цель закрыта. Принятая работа идёт в main.",
        }.get(str(reason), "Работа отменена. Сохранённые результаты не удалены.")
        action = "Сейчас от тебя ничего не требуется."
    elif lifecycle == "completed" and isinstance(view.get("owner_acceptance"), dict):
        accepted = cast(Mapping[str, object], view["owner_acceptance"])
        heading = "✅ **ПРИНЯТО · Руководитель**"
        now = f"Результат влит в {literal_markdown(accepted.get('branch', 'main'))}."
        action = "Можно дать новое поручение."
    elif lifecycle == "completed":
        confirmed = view.get("completion_confirmed") is True
        heading = (
            "✅ **ГОТОВО · Руководитель**" if confirmed else "🟡 **НУЖНА ПРОВЕРКА · Руководитель**"
        )
        covered = view.get("covered")
        checked = len(covered) if isinstance(covered, list) else 0
        now = (
            "🔍 Независимая проверка подтвердила результат."
            + (f" Условий проверено: {checked}." if checked else "")
            if confirmed
            else "Готовность результата пока не подтверждена."
        )
        # The buttons under the finished card already name the owner's choice.
        action = "" if confirmed else "Нужно проверить результат."
    elif lifecycle == "draft" and view.get("planning"):
        heading = "⏳ **ГОТОВЛЮ РАБОТУ · Руководитель**"
        now = "Изучаю проект и решаю, как лучше сделать."
        action = ""
    elif lifecycle == "draft":
        heading = "💬 **ОБСУЖДЕНИЕ · Руководитель**"
        now = "Обсуждаем запрос и уточняем следующий шаг."
        action = "Напиши сообщение в этом топике."
    elif reason == "plan_approval":
        heading = "🟡 **ПЛАН ГОТОВ · Руководитель**"
        now = "План подготовлен. Работа ещё не запущена."
        action = "Выбери действие под карточкой плана."
    elif reason == "pending_close":
        heading = "⏳ **ЗАКРЫВАЮ · Руководитель**"
        now = "Закрываю после вливания принятой работы."
        action = "Сейчас от тебя ничего не требуется."
    elif lifecycle == "waiting" and reason != "wait_for":
        heading = (
            "🔴 **ОШИБКА · Руководитель**"
            if reason in _ERROR_REASONS
            else "🟡 **НУЖНО РЕШЕНИЕ · Руководитель**"
        )
        failure = view.get("model_failure") or {}
        failure = failure if isinstance(failure, dict) else {}
        model_text = model_failure_text(
            str(reason),
            category=failure.get("category"),
            retries=failure.get("retries", 0),
            profile_id=failure.get("profile_id"),
            tried_profiles=failure.get("tried_profiles") or (),
            retry_at=failure.get("retry_at"),
        )
        now = model_text or reason_text(reason)
        action = (
            ""
            if model_text
            else (
                "Ответь на сообщение с вопросом."
                if view.get("question")
                else "Уточни следующий шаг."
            )
        )
    elif view.get("current_package_status") == "paused":
        heading = "🟡 **РАБОТА ПРИОСТАНОВЛЕНА · Руководитель**"
        now = "Текущая задача остановлена. Готовность цели пока не подтверждена."
        action = "Нужно уточнить следующий шаг."
    else:
        heading = "⏳ **В РАБОТЕ · Руководитель**"
        now = _work_line(view)
        action = _check_line(view)
    # The planner's title names the goal; the owner's raw message is a stream of thought
    # (live pilot 2026-10-25). Before a plan exists the request is all there is.
    title = view.get("package_title")
    subject = (
        f"**{_preview(title)}**"
        if isinstance(title, str) and title.strip()
        else _preview(view.get("request")) or "Текущая цель"
    )
    if lifecycle == "completed":
        lines = [subject, *_done_lines(view), *_figures_line(view.get("outputs")), now, action]
    else:
        lines = [subject, now, action]
    return heading + "\n\n" + "\n".join(line for line in lines if line)


def _work_line(view: Mapping[str, object]) -> str:
    """The one thing happening now, not the plan."""
    if view.get("planning"):
        return "Решаю, как лучше сделать."
    status = view.get("current_package_status")
    if status in {"completed", "failed", "blocked", "stopped"}:
        return "Проверяю результат и выбираю следующий шаг."
    if status is None:
        return "Готовлю план работы."
    items = _progress(view)
    if status != "running" or len(items) < 2:
        return "Начинаю работу." if status != "running" else "Работаю."
    position = next(
        (n for n, item in enumerate(items, 1) if item.get("status") not in _SETTLED), len(items)
    )
    return f"Шаг {position} из {len(items)}: {_preview(items[position - 1].get('summary'), 120)}"


def _check_line(view: Mapping[str, object]) -> str:
    """How the result will be judged, in one sentence."""
    check = owner_sentence(view.get("check"), 160)
    return f"🔍 В конце отдельная проверка: {literal_markdown(check)}" if check else ""


def _progress(view: Mapping[str, object]) -> list[Mapping[str, object]]:
    progress = view.get("progress")
    return [item for item in progress if isinstance(item, Mapping)] if progress else []  # type: ignore[attr-defined]


def _done_lines(view: Mapping[str, object]) -> list[str]:
    """At most three lines on what was done; the rest is a count."""
    done = [item for item in _progress(view) if item.get("status") == "completed"]
    texts = [
        _kind_prefix(item) + _preview(item.get("summary") or item.get("goal"), 140) for item in done
    ]
    if len(texts) == 1 and texts[0] == _preview(view.get("package_title"), 140):
        return []
    shown = texts if len(texts) <= _DONE_LINES else texts[: _DONE_LINES - 1]
    lines = [f"• {text}" for text in shown]
    if len(texts) > len(shown):
        lines.append(f"• и ещё {len(texts) - len(shown)}")
    return lines


def _figures_line(outputs: object) -> list[str]:
    """Key numbers of delivered data, from the system's own records."""
    files: dict[str, int] = {}
    processed = 0
    for entry in outputs if isinstance(outputs, list) else []:
        if not isinstance(entry, Mapping):
            continue
        if entry.get("source") == "detached_run":
            processed += _count(entry.get("done"))
        listed = entry.get("files")
        for file in listed if isinstance(listed, list) else []:
            if isinstance(file, Mapping) and file.get("change") != "removed":
                files.setdefault(str(file.get("path")), _rows(file))
    parts = []
    if files:
        parts.append(f"файлов с данными — {_thousands(len(files))}")
    if rows := sum(files.values()):
        parts.append(f"строк — {_thousands(rows)}")
    if processed:
        parts.append(f"обработано — {_thousands(processed)}")
    return ["📊 В цифрах: " + ", ".join(parts) + "."] if parts else []


def _rows(file: Mapping[str, object]) -> int:
    tables = file.get("sqlite_rows")
    if isinstance(tables, Mapping):
        return sum(_count(value) for value in tables.values())
    return _count(file.get("lines"))


def _count(value: object) -> int:
    return value if isinstance(value, int) and value > 0 else 0


def _thousands(value: int) -> str:
    return f"{value:,}".replace(",", " ")


def _kind_prefix(item: Mapping[str, object]) -> str:
    """Names work that is not code; ordinary items stay as they were."""
    kind = parse_work_kind(item.get("work_kind"))
    return "" if kind is WorkKind.CODE else f"{LABELS[kind]}: "


def render_question(
    question: str,
    version: int,
    *,
    goal_id: str = "",
    has_options: bool = False,
    model_failure: bool = False,
) -> str:
    """Identity/version live in the delivery binding, never in the visible text."""
    if model_failure:
        return "🔴 **СБОЙ МОДЕЛИ**\n\n" + literal_markdown(owner_text(question))
    return "\n\n".join(
        (
            "🟡 **ВОПРОС · Руководитель**",
            literal_markdown(owner_text(question)),
            "Ответь на это сообщение или выбери кнопку ниже."
            if has_options
            else "Ответь на это сообщение.",
        )
    )


def render_answered_question(question: str, answer: str) -> str:
    parts = ["✅ **ОТВЕТ ПРИНЯТ · Руководитель**"]
    if question.strip():
        parts.append(literal_markdown(owner_text(question)))
    parts.append(f"**Твой ответ:** {literal_markdown(short_owner_text(answer, 200))}")
    return "\n\n".join(parts)


def render_goal_details(view: Mapping[str, object]) -> str:
    covered, missing = view.get("covered"), view.get("missing")
    done = len(covered) if isinstance(covered, list) else 0
    left = len(missing) if isinstance(missing, list) else 0
    reason = view.get("waiting_reason")
    blocker = (
        "Нужно одобрить план кнопкой под его карточкой."
        if reason == "plan_approval"
        else owner_text(view["question"])
        if view.get("question")
        else reason_text(reason)
        if reason and reason != "wait_for"
        else "Сейчас препятствий нет."
    )
    rows = [
        "**ПОДРОБНОСТИ · Руководитель**",
        "**Цель:** " + _preview(view.get("request"), 240),
        f"**Сделано:** подтверждено условий готовности — {done}.",
        f"**Осталось:** проверить условий — {left}."
        if left
        else "**Осталось:** подтвердить итоговый результат."
        if not view.get("completion_confirmed")
        else "**Осталось:** работа завершена.",
        "**Что мешает:** " + literal_markdown(blocker),
        "**Что можно сделать:** "
        + (
            "выбрать действие под карточкой плана."
            if reason == "plan_approval"
            else "ответить на сообщение с вопросом."
            if view.get("question")
            else "разрешить продолжение работы."
            if view.get("lifecycle") == "paused"
            else "написать руководителю, если нужно изменить задачу."
        ),
    ]
    progress = view.get("progress")
    if isinstance(progress, list) and progress:
        done_items = [item for item in progress if item.get("status") == "completed"]
        left_items = [item for item in progress if item.get("status") != "completed"]
        rows[2] = "**Сделано:** " + (
            "; ".join(_kind_prefix(item) + _preview(item["summary"], 240) for item in done_items)
            or "пока нет завершённых задач."
        )
        rows[3] = "**Осталось:** " + (
            "; ".join(_kind_prefix(item) + _preview(item["summary"], 240) for item in left_items)
            or "проверить итоговый результат."
        )
    if view.get("owner_answer"):
        rows.append(
            "**Твой последний ответ**\n\n" + _literal_block(owner_text(view["owner_answer"]))
        )
    return "\n\n".join(rows)


def render_goal_contract(view: Mapping[str, object]) -> str:
    """Lossless source text: no preview clipping, inferred summary or model HTML."""
    rows = ["**ПОЛНОЕ ЗАДАНИЕ · Руководитель**", _literal_block(view.get("request") or "")]
    if view.get("scope") and view["scope"] != view.get("request"):
        rows.append("**Область работы**\n\n" + _literal_block(view["scope"]))
    criteria = view.get("criteria")
    if isinstance(criteria, list):
        rows.append(
            "**Критерии готовности**\n\n"
            + "\n\n".join(
                f"Критерий {index}\n\n{_literal_block(item['description'])}"
                for index, item in enumerate(criteria, 1)
                if isinstance(item, dict) and "description" in item
            )
        )
    rows.append("/lead_status — текущее состояние")
    return "\n\n".join(rows)


def render_goal_debug(view: Mapping[str, object]) -> str:
    rows = ["**Технические подробности**"]
    for label, key in (
        ("Цель", "goal_id"),
        ("Версия", "version"),
        ("Версия задания", "scope_revision"),
        ("Состояние", "lifecycle"),
        ("Причина", "waiting_reason"),
        ("Пакет", "current_package_id"),
        ("Ветка", "integration_branch"),
        ("Коммит", "result_commit"),
    ):
        if view.get(key) is not None:
            rows.append(f"{label}: {literal_markdown(view[key])}")
    limits = view.get("work_limits")
    if isinstance(limits, dict):
        rows.append(
            "Лимиты: "
            + "; ".join(
                f"{label} — "
                + (
                    literal_markdown(limits[key])
                    if limits.get(key) is not None
                    else "без ограничения"
                )
                for label, key in (
                    ("пакетов", "max_packages"),
                    ("задач в пакете", "max_items_per_package"),
                )
            )
        )
    covered = view.get("covered")
    criteria = view.get("criteria")
    if isinstance(covered, list) and isinstance(criteria, list):
        rows.append(
            "**Проверка критериев**\n"
            + "\n".join(
                ("Подтверждён: " if item.get("id") in covered else "Не подтверждён: ")
                + literal_markdown(item.get("description", ""))
                for item in criteria
                if isinstance(item, dict)
            )
        )
    if view.get("owner_answer"):
        rows.append("**Твой последний ответ**\n\n" + _literal_block(view["owner_answer"]))
    return "\n\n".join(rows)
