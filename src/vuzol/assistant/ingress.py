"""Messages and buttons in the assistant topic become durable assistant work."""

from __future__ import annotations

import re
import uuid
from contextlib import suppress
from datetime import timedelta
from typing import Any

from sqlalchemy import func, select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from telegram import CallbackQuery, Message, Update
from telegram.error import TelegramError

from vuzol.assistant import ASSISTANT_DESTINATION
from vuzol.config import Settings
from vuzol.inbox.todos import complete_from_view, enqueue_todo_view
from vuzol.leadership.memory_view import (
    enqueue_owner_memory_view,
    forget_from_owner_memory_view,
)
from vuzol.storage.models import AssistantEntry, TransactionalOutbox
from vuzol.storage.types import DeliveryStatus

# A few seconds for a second message to join the first before the assistant answers.
SETTLE_SECONDS = 2.0
# s/e: send or edit a plan; m<n>/x: take an offer from mail, or none of them;
# b<n>: run a browser action the owner confirms; u: undo a memory review.
_BUTTON = re.compile(r"^as:([sexu]|[mb]\d{1,2}):([0-9a-f]{32})$")
# ✅ under a todo list (inbox/todos.py) and 🗑 under a memory view (leadership/memory_view.py).
_TODO_DONE = re.compile(r"^as:d:([0-9a-f]{32})$")
_FORGET = re.compile(r"^v1:mf:([0-9a-f]{32})$")
# Views that need no model: a command, or the usual words and nothing else.
_SHOW_TODOS = re.compile(
    r"^(?:/todo(?:@\w+)?|(?:(?:покажи|открой|дай)\s+)?(?:мне\s+)?(?:мо[йи]\s+)?"
    r"(?:ту[\s-]?ду|todo)(?:[\s-]?лист)?)[\s.!?]*$",
    re.IGNORECASE,
)
_SHOW_MEMORY = re.compile(
    r"^(?:/(?:lead_)?memory(?:@\w+)?|(?:покажи|открой)\s+(?:свою\s+)?память)[\s.!?]*$",
    re.IGNORECASE,
)
_BUTTON_NOTES = {
    "s": "🚀 Отправляю…",
    "e": "✏️ Жду правку",
    "m": "👌",
    "b": "🌐 Выполняю…",
    "x": "Ок, пропускаю",
    "u": "↩️ Возвращаю…",
}


def is_assistant_update(update: Update, settings: Settings) -> bool:
    config = settings.assistant
    message, user = update.effective_message, update.effective_user
    if not (
        config.enabled
        and message is not None
        and user is not None
        and user.id in settings.allowed_user_ids
    ):
        return False
    if (message.chat_id, message.message_thread_id) == (config.chat_id, config.message_thread_id):
        return True
    # Owner 2026-11-26: news are discussed with the assistant in the news topic, by a reply.
    # The 👍 · 💾 · 👎 under the news stay the monitor's.
    monitor, query = settings.monitor, update.callback_query
    return (
        monitor.enabled
        and monitor.discussion
        and monitor.message_thread_id is not None
        and message.chat_id == monitor.chat_id
        and message.message_thread_id == monitor.message_thread_id
        and (query is None or (query.data or "").startswith("as:"))
    )


async def accept_assistant_update(
    factory: async_sessionmaker[AsyncSession], settings: Settings, update: Update
) -> bool:
    message, user = update.effective_message, update.effective_user
    if message is None or user is None or not is_assistant_update(update, settings):
        return False
    if update.callback_query is not None:
        return await _accept_button(factory, settings, update, user.id)
    text = message.text or message.caption or ""
    voice = message.voice or message.audio
    if not text.strip() and voice is None:
        return True  # Service messages, stickers: nothing to answer.
    if await _show_view(factory, settings, message, user.id, text.strip()):
        return True
    entry_id = uuid.uuid4()
    async with factory.begin() as session:
        result = await session.execute(
            insert(AssistantEntry)
            .values(
                id=entry_id,
                chat_id=message.chat_id,
                message_thread_id=message.message_thread_id,
                role="owner",
                body=text,
                telegram_message_id=message.message_id,
                reply_to_message_id=(
                    message.reply_to_message.message_id
                    if message.reply_to_message is not None
                    and message.reply_to_message.message_id != message.message_thread_id
                    else None
                ),
                dispatches=[],
            )
            .on_conflict_do_nothing(constraint="uq_assistant_entry_message")
        )
        if not result.rowcount:  # type: ignore[attr-defined]
            return True  # A redelivered update.
        await schedule(
            session,
            operation="turn",
            key=turn_key(message.chat_id, message.message_id),
            payload={
                "entry_id": str(entry_id),
                "user_id": user.id,
                # The nightly memory review reads only what the owner typed or spoke: never
                # a forward, an inline bot's text or the transcript of an audio file.
                "own_words": (
                    message.forward_origin is None
                    and message.via_bot is None
                    and message.audio is None
                ),
                "voice": (
                    {"file_id": voice.file_id, "mime": voice.mime_type or "audio/ogg"}
                    if voice is not None
                    else None
                ),
            },
            delay=SETTLE_SECONDS,
        )
    return True


async def _show_view(
    factory: async_sessionmaker[AsyncSession],
    settings: Settings,
    message: Message,
    user_id: int,
    text: str,
) -> bool:
    """The todo list or the owner memory, sent at once and without the model."""
    config = settings.assistant
    chat_id, thread_id = message.chat_id, message.message_thread_id
    if thread_id is None or (chat_id, thread_id) != (config.chat_id, config.message_thread_id):
        return False  # The news topic has no views.
    if _SHOW_TODOS.match(text):
        async with factory.begin() as session:
            await enqueue_todo_view(
                session,
                owner_user_id=user_id,
                chat_id=chat_id,
                thread_id=thread_id,
                timezone=config.timezone,
                key=f"assistant:todos:{chat_id}:{message.message_id}",
            )
        return True
    if _SHOW_MEMORY.match(text):
        async with factory.begin() as session:
            await enqueue_owner_memory_view(
                session,
                chat_id=chat_id,
                thread_id=thread_id,
                key=f"assistant:memory:{chat_id}:{message.message_id}",
            )
        return True
    return False


async def _accept_view_button(
    factory: async_sessionmaker[AsyncSession],
    settings: Settings,
    query: CallbackQuery,
    update: Update,
    user_id: int,
) -> str | None:
    """Apply a button of a todo list or a memory view; what to answer, None for others."""
    message, data = update.effective_message, query.data or ""
    if message is None or message.message_thread_id is None:
        return None
    chat_id, thread_id = message.chat_id, message.message_thread_id
    if match := _TODO_DONE.match(data):
        done = await complete_from_view(
            factory,
            item_id=uuid.UUID(hex=match.group(1)),
            owner_user_id=user_id,
            chat_id=chat_id,
            thread_id=thread_id,
            message_id=message.message_id,
            timezone=settings.assistant.timezone,
            key=f"assistant:todos:{query.id}",
        )
        return "✅ Сделано" if done else "Уже закрыто"
    if match := _FORGET.match(data):
        async with factory.begin() as session:
            forgotten = await forget_from_owner_memory_view(
                session,
                note_id=uuid.UUID(hex=match.group(1)),
                chat_id=chat_id,
                thread_id=thread_id,
                message_id=message.message_id,
                key=f"assistant:memory:{query.id}",
            )
        return "🧹 Забыла" if forgotten else "Этой заметки уже нет"
    return None


async def _accept_button(
    factory: async_sessionmaker[AsyncSession], settings: Settings, update: Update, user_id: int
) -> bool:
    query = update.callback_query
    assert query is not None and query.message is not None
    note = await _accept_view_button(factory, settings, query, update, user_id)
    if note is not None:
        with suppress(TelegramError):
            await query.answer(text=note)
        return True
    match = _BUTTON.match(query.data or "")
    if match is None:
        return True
    async with factory.begin() as session:
        await schedule(
            session,
            operation="button",
            key=f"assistant:button:{query.id}",
            payload={
                "action": match.group(1),
                "entry_id": str(uuid.UUID(hex=match.group(2))),
                "user_id": user_id,
            },
        )
    with suppress(TelegramError):
        await query.answer(text=_BUTTON_NOTES[match.group(1)[0]])
    return True


def turn_key(chat_id: int, message_id: int) -> str:
    """The key of the turn a message in the topic schedules."""
    return f"assistant:turn:{chat_id}:{message_id}"


async def schedule(
    session: AsyncSession,
    *,
    operation: str,
    key: str,
    payload: dict[str, Any],
    delay: float = 0,
) -> None:
    if await session.scalar(
        select(TransactionalOutbox.id).where(TransactionalOutbox.idempotency_key == key)
    ):
        return
    session.add(
        TransactionalOutbox(
            destination=ASSISTANT_DESTINATION,
            operation_type=operation,
            linked_entity_type="assistant",
            linked_entity_id=uuid.uuid4(),
            idempotency_key=key,
            payload=payload,
            status=DeliveryStatus.PENDING,
            available_at=func.now() + timedelta(seconds=delay),
        )
    )
    await session.flush()
