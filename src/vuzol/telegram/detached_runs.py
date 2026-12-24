"""The one self-updating card of a detached run, and its owner-only stop button."""
# ruff: noqa: RUF001

import hashlib
import uuid
from datetime import UTC, datetime

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from vuzol.execution.detached_runs import (
    ACTIVE_STATES,
    LOCAL_NODE,
    UNSEEN_AFTER,
    duration_text,
    eta_seconds,
    percent,
    request_cancel,
    resumable,
)
from vuzol.storage.models import DetachedRun
from vuzol.storage.unit_of_work import UnitOfWork
from vuzol.telegram.domain import ControlUpdate, IngressResult, IngressStatus
from vuzol.telegram.projections import telegram_html

STOP_LABEL = "⏹ Остановить"
STOPPING_TEXT = "⏹ Останавливаю прогон."
STOPPED_TEXT = "Прогон уже остановлен или закончился."

_BAR_CELLS = 10
_ICONS = {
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


def card_html(run: DetachedRun, now: datetime) -> str:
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
    where = "этот сервер" if run.node == LOCAL_NODE else run.node
    origin = " · продолжение прошлого прогона" if run.resumed_from_id is not None else ""
    lines.append(f"Где: {telegram_html(where)}{origin}")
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
    """Stop one run. The caller has authorized the user and resolved the topic's project."""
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
        result = await _stop(uow.session, update, project_id)
        await uow.inbox.mark_processed(
            inbox_id, entity_type="detached_run", entity_id=update.detached_run_id
        )
    return result


async def _stop(session: AsyncSession, update: ControlUpdate, project_id: str) -> IngressResult:
    # The row lock serializes two presses and the poller; the first decision stands.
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
    if not await request_cancel(session, run, actor=str(update.user_id)):
        return IngressResult(status=IngressStatus.DUPLICATE, reason="detached_run_ended")
    return IngressResult(status=IngressStatus.HANDLED, reason="detached_run_stopping")


async def load_card(
    session: AsyncSession, run_id: uuid.UUID
) -> tuple[DetachedRun, str, _Buttons] | None:
    """The card as the row is now; a late delivery never shows an older state."""
    run = await session.get(DetachedRun, run_id)
    return None if run is None else (run, card_html(run, datetime.now(UTC)), stop_buttons(run))
