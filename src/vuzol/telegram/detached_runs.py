"""The one self-updating card of a detached run, and its owner-only stop button."""
# ruff: noqa: RUF001

import hashlib
import shlex
import uuid
from datetime import UTC, datetime
from decimal import Decimal

from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from vuzol.execution.compute_targets import HF_HARDWARE, TARGET_TITLES, affordable_seconds
from vuzol.execution.detached_runs import (
    ACTIVE_STATES,
    LOCAL_NODE,
    UNSEEN_AFTER,
    batch_text,
    duration_text,
    enqueue_card,
    eta_seconds,
    percent,
    record_state,
    request_cancel,
    resumable,
    usd,
)
from vuzol.storage.models import DetachedRun
from vuzol.storage.unit_of_work import UnitOfWork
from vuzol.telegram.domain import ControlUpdate, IngressResult, IngressStatus
from vuzol.telegram.projections import telegram_html

STOP_LABEL = "⏹ Остановить"
STOPPING_TEXT = "⏹ Останавливаю прогон."
STOPPED_TEXT = "Прогон уже остановлен или закончился."
APPROVED_TEXT = "✅ Запускаю."
DECLINED_TEXT = "❌ Запуск отменён."
DECIDED_TEXT = "По этому запуску решение уже принято."
BUSY_TEXT = "В проекте уже идёт прогон. Нажми ещё раз, когда он закончится."

_BAR_CELLS = 10
_COMMAND_CHARS = 900
_ICONS = {
    "proposed": "💳",
    "queued": "⏳",
    "running": "🏃",
    "completed": "✅",
    "stalled": "🟠",
    "failed": "🔴",
    "cancelled": "⏹",
}
_FINAL_TEXT = {
    "completed": "Готово",
    "stalled": "Остановлен: завис",
    "failed": "Не удалось",
    "cancelled": "Остановлен",
}

_Buttons = tuple[tuple[tuple[str, str], ...], ...]


def card_buttons(run: DetachedRun) -> _Buttons:
    if run.state == "proposed":
        return (
            (
                ("✅ Запустить", f"v3:cj:go:{run.id.hex}"),
                ("❌ Отмена", f"v3:cj:no:{run.id.hex}"),
            ),
        )
    return stop_buttons(run)


def stop_buttons(run: DetachedRun) -> _Buttons:
    if run.state not in ACTIVE_STATES or run.outcome is not None:
        return ()
    return (((STOP_LABEL, f"v3:dr:stop:{run.id.hex}"),),)


def _status(run: DetachedRun, now: datetime) -> str:
    if run.state in _FINAL_TEXT:
        text = _FINAL_TEXT[run.state]
        if run.started_at is not None and run.finished_at is not None:
            spent = duration_text((run.finished_at - run.started_at).total_seconds())
            text += f" · работал {spent}"
        return text
    if run.outcome == "completed":
        return "Программа закончила, сохраняю результаты"
    if run.outcome is not None:
        return "Останавливаю и сохраняю результаты"
    if run.state == "queued":
        return "Ждёт очереди"
    if run.container_id is None:
        return "Готовлю запуск"
    if run.last_seen_at is not None and now - run.last_seen_at >= UNSEEN_AFTER:
        return f"Нет связи с узлом {duration_text((now - run.last_seen_at).total_seconds())}"
    return "Работает"


def _progress(run: DetachedRun) -> str | None:
    share = percent(run.done_count, run.total_count)
    if share is None:
        return f"Обработано: {run.done_count}" if run.done_count else None
    filled = share * _BAR_CELLS // 100
    bar = "▓" * filled + "░" * (_BAR_CELLS - filled)
    return f"{bar} {share}% · {run.done_count} из {run.total_count}"


def proposal_html(run: DetachedRun) -> str:
    """Everything the owner agrees to pay for. Only the title, reason and command are the lead's."""
    assert run.max_spend_usd is not None and run.compute_rate_micro_usd is not None
    spec = run.compute_spec or {}
    hardware = HF_HARDWARE[spec["hardware_flavor"]]
    machine = [
        hardware.name,
        f"{hardware.resources.cpu} CPU",
        f"{hardware.resources.memory_mb // 1024} ГБ памяти",
    ]
    if hardware.resources.gpu_flavor is not None:
        gpu = hardware.resources.gpu_flavor.upper()
        machine.append(f"{gpu} {hardware.gpu_memory_gb} ГБ")
    paid = affordable_seconds(run.max_spend_usd, run.compute_rate_micro_usd)
    command = shlex.join(run.command)
    hidden = len(command) - _COMMAND_CHARS
    shown = command[:_COMMAND_CHARS] + ("…" if hidden > 0 else "")
    lines = [
        f"{_ICONS['proposed']} <b>Платный запуск: {telegram_html(run.title)}</b>",
        "Ждёт твоего решения",
        "",
        f"<b>Где:</b> {telegram_html(TARGET_TITLES.get(run.node, run.node))}",
        f"<b>Железо:</b> {telegram_html(' · '.join(machine))}, {usd(hardware.usd_per_hour)} в час",
        f"<b>Предел расходов:</b> {usd(run.max_spend_usd)}, хватит на {duration_text(paid)}",
        f"<b>Предельный срок:</b> {duration_text(run.max_duration_seconds)}",
        f"<b>Разрешённые сайты:</b> {telegram_html(', '.join(spec['allowed_hosts']))}",
        "⚠️ Исполнитель сам не ограничивает сеть: программа технически может открыть и другие.",
        f"<b>Секреты:</b> {telegram_html(', '.join(spec['secret_names']) or 'нет')}",
        f"<b>Образ:</b> <code>{telegram_html(spec['image'])}</code>",
        f"<b>Команда:</b> <code>{telegram_html(shown)}</code>",
    ]
    if hidden > 0:
        lines.append(f"⚠️ Показано не всё: скрыто символов {hidden}.")
    lines += ["", f"<b>Зачем, по словам лида:</b> {telegram_html(spec['reason'])}"]
    return "\n".join(lines)


def _place(run: DetachedRun) -> str:
    if run.compute_target is not None:
        flavor = (run.compute_spec or {}).get("hardware_flavor", "")
        return f"{TARGET_TITLES.get(run.compute_target, run.compute_target)} · {flavor}"
    return "этот сервер" if run.node == LOCAL_NODE else run.node


def card_html(run: DetachedRun, now: datetime) -> str:
    if run.state == "proposed":
        return proposal_html(run)
    lines = [f"{_ICONS[run.state]} <b>{telegram_html(run.title)}</b>", _status(run, now)]
    progress = _progress(run)
    if progress is not None:
        lines.append(progress)
    details = []
    if run.error_count:
        details.append(f"ошибок: {run.error_count}")
    left = eta_seconds(run, now) if run.state == "running" and run.outcome is None else None
    if left:
        details.append(f"осталось примерно {duration_text(left)}")
    if details:
        line = " · ".join(details)
        lines.append(line[0].upper() + line[1:])
    origin = " · продолжение прошлого прогона" if run.resumed_from_id is not None else ""
    lines.append(f"Где: {telegram_html(_place(run))}{origin}")
    if run.max_spend_usd is not None and run.approved_at is not None:
        spent = usd(run.spent_usd or Decimal(0))
        lines.append(f"Потрачено примерно {spent} из {usd(run.max_spend_usd)}")
    if run.batch_profile is not None:
        lines.append(f"Модель {telegram_html(run.batch_profile)}: {batch_text(run)}")
    if run.artifacts:
        lines.append(f"Получено файлов: {run.artifacts['total_files']}")
    if run.error_summary and (run.state in _FINAL_TEXT or run.outcome is not None):
        # The log tail below the first line is for the lead.
        lines.append(f"Причина: {telegram_html(run.error_summary.splitlines()[0][:300])}")
    if run.progress_note:
        lines.append(f"<i>{telegram_html(run.progress_note[:300])}</i>")
    if resumable(run):
        lines.append("Можно продолжить с сохранённого места: напиши лиду.")
    return "\n".join(lines)


async def apply_detached_run_control(
    session_factory: async_sessionmaker[AsyncSession], update: ControlUpdate, project_id: str
) -> IngressResult:
    """Stop one run, or decide on a proposed one.

    The caller has authorized the user and resolved the topic's project.
    """
    async with UnitOfWork(session_factory) as uow:
        inbox_id, created = await uow.inbox.receive_once(
            source="telegram_callback",
            consumer=f"bot:{update.bot_id}",
            external_event_id=str(update.update_id),
            payload_hash=hashlib.sha256(update.model_dump_json().encode()).hexdigest(),
        )
        if not created:
            return IngressResult(status=IngressStatus.DUPLICATE)
        assert uow.session is not None
        result = await _apply(uow.session, update, project_id)
        await uow.inbox.mark_processed(
            inbox_id, entity_type="detached_run", entity_id=update.detached_run_id
        )
    return result


async def _apply(session: AsyncSession, update: ControlUpdate, project_id: str) -> IngressResult:
    """The row lock serializes two presses and the poller; the first decision stands."""
    run = await session.get(DetachedRun, update.detached_run_id, with_for_update=True)
    if (
        run is None
        or run.project_id != project_id
        or (run.chat_id, run.thread_id) != (update.chat_id, update.message_thread_id)
        or run.owner_user_id != update.user_id
    ):
        return IngressResult(status=IngressStatus.REJECTED, reason="outside_scope")
    if run.card_message_id is None:
        # The press proves which message the card is, even if its send was never confirmed.
        run.card_message_id = update.message_id
    if update.action_kind in {"compute_job_go", "compute_job_cancel"}:
        return await _decide(session, run, update)
    if run.state == "proposed" or not await request_cancel(session, run, actor=str(update.user_id)):
        return IngressResult(status=IngressStatus.DUPLICATE, reason="detached_run_ended")
    return IngressResult(status=IngressStatus.HANDLED, reason="detached_run_stopping")


async def _decide(session: AsyncSession, run: DetachedRun, update: ControlUpdate) -> IngressResult:
    """One press approves exactly the stored request, or ends it. Nothing starts here."""
    actor = str(update.user_id)
    if run.state != "proposed":
        return IngressResult(status=IngressStatus.DUPLICATE, reason="compute_job_decided")
    if update.action_kind == "compute_job_cancel":
        await request_cancel(session, run, actor=actor)
        return IngressResult(status=IngressStatus.HANDLED, reason="compute_job_declined")
    try:
        # One active run per project: the unique index refuses while another one works.
        async with session.begin_nested():
            run.approved_by_user_id = update.user_id
            run.approved_at = datetime.now(UTC)
            run.state = "queued"
            await session.flush()
    except IntegrityError:
        return IngressResult(status=IngressStatus.REJECTED, reason="compute_job_busy")
    record_state(session, run, "proposed", actor)
    await enqueue_card(session, run)
    return IngressResult(status=IngressStatus.HANDLED, reason="compute_job_approved")


async def load_card(
    session: AsyncSession, run_id: uuid.UUID
) -> tuple[DetachedRun, str, _Buttons] | None:
    """The card as the row is now; a late delivery never shows an older state."""
    run = await session.get(DetachedRun, run_id)
    return None if run is None else (run, card_html(run, datetime.now(UTC)), card_buttons(run))
