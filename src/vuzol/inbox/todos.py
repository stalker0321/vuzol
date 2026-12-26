"""The owner's todos: inbox records with a state, a due date and an important flag."""

from __future__ import annotations

import re
import uuid
from collections.abc import Iterable, Sequence
from datetime import UTC, datetime
from os.path import commonprefix
from typing import Any
from zoneinfo import ZoneInfo

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from vuzol.storage.models import InboxItem, TelegramMessageLink, TransactionalOutbox
from vuzol.telegram.projections import TELEGRAM_TEXT_LIMIT, enqueue_chat_notice, telegram_html

TODO_TAGS = frozenset({"todo", "туду"})
# Open todos the assistant sees and one list message shows.
TODO_LIMIT = 30
# The list message; it is redrawn in place after every ✅.
TODO_ROLE_PREFIX = "td:"
_TITLE_CHARS = 80
_INTRO_CHARS = 300
_BUTTONS_PER_ROW = 5
_FILLERS = frozenset({"в", "во", "на", "и", "к", "по", "the", "a", "to"})
# Birthday rules («ДР <имя>») carry the todo tag, but there is nothing to check off.
_BIRTHDAY = "ДР"


def is_todo(title: str, tags: Iterable[str]) -> bool:
    """Whether a record saved with these tags is a todo."""
    return _BIRTHDAY not in title and any(tag.strip().lower() in TODO_TAGS for tag in tags)


def _words(title: str) -> list[str]:
    words = re.findall(r"\w+", title.casefold().replace("ё", "е"))
    return [word for word in words if word not in _FILLERS] or words


def _same_word(one: str, other: str) -> bool:
    """Equal, or two forms of one word; numbers must be equal."""
    if one == other:
        return True
    if any(char.isdigit() for char in one + other):
        return False
    shared = len(commonprefix([one, other]))
    return shared >= 3 and shared >= max(len(one), len(other)) - 2


def same_todo(one: str, other: str) -> bool:
    """Near-identical titles: the same words in any order, form, case and punctuation."""
    left, right = _words(one), _words(other)
    if not left or not right:
        return one.strip() == other.strip()
    if len(left) != len(right):
        return False
    for word in left:
        match = next((item for item in right if item == word), None) or next(
            (item for item in right if _same_word(word, item)), None
        )
        if match is None:
            return False
        right.remove(match)
    return True


async def open_todos(
    session: AsyncSession, owner_user_id: int, *, limit: int | None = None
) -> list[InboxItem]:
    """Important ones first, then by due date, then the oldest."""
    return list(
        await session.scalars(
            select(InboxItem)
            .where(
                InboxItem.owner_user_id == owner_user_id,
                InboxItem.todo_state == "open",
                InboxItem.removed_at.is_(None),
            )
            .order_by(
                InboxItem.todo_important.desc(),
                InboxItem.due_at.asc().nulls_last(),
                InboxItem.created_at,
                InboxItem.id,
            )
            .limit(limit)
        )
    )


async def open_duplicate(
    session: AsyncSession, owner_user_id: int, title: str, *, besides: uuid.UUID | None = None
) -> InboxItem | None:
    """An open todo with a near-identical title. Until commit, no other save can add one."""
    await session.execute(
        select(func.pg_advisory_xact_lock(func.hashtextextended(f"todos:{owner_user_id}", 0)))
    )
    return next(
        (
            item
            for item in await open_todos(session, owner_user_id)
            if item.id != besides and same_todo(item.title, title)
        ),
        None,
    )


async def lock_open_todo(
    session: AsyncSession, owner_user_id: int, value: str | uuid.UUID
) -> InboxItem | None:
    try:
        item_id = value if isinstance(value, uuid.UUID) else uuid.UUID(value)
    except ValueError:
        return None
    item: InboxItem | None = await session.scalar(
        select(InboxItem)
        .where(
            InboxItem.id == item_id,
            InboxItem.owner_user_id == owner_user_id,
            InboxItem.todo_state == "open",
            InboxItem.removed_at.is_(None),
        )
        .with_for_update()
        .execution_options(populate_existing=True)
    )
    return item


def close_todo(item: InboxItem, state: str = "done") -> None:
    item.todo_state = state
    item.done_at = datetime.now(UTC) if state == "done" else None


def todos_view(items: Sequence[InboxItem], tz: ZoneInfo, now: datetime) -> list[dict[str, Any]]:
    """Open todos as the model sees them."""
    return [
        {
            "id": str(item.id),
            "title": item.title,
            "due_at": (
                item.due_at.astimezone(tz).isoformat(timespec="minutes") if item.due_at else None
            ),
            "todo_important": item.todo_important,
            "age_days": max(0, (now - item.created_at).days),
        }
        for item in items
    ]


def due_text(due_at: datetime, tz: ZoneInfo) -> str:
    """The end of a day stands for the day itself."""
    local = due_at.astimezone(tz)
    return local.strftime("%d.%m" if (local.hour, local.minute) == (23, 59) else "%d.%m %H:%M")


def _line(number: int, item: InboxItem, tz: ZoneInfo, now: datetime) -> str:
    title = " ".join(item.title.split())
    if len(title) > _TITLE_CHARS:
        title = title[: _TITLE_CHARS - 1] + "…"
    line = f"{number}. {'❗ ' if item.todo_important else ''}{title}"
    if item.due_at is not None:
        line += f" — {'⏳ ' if item.due_at < now else ''}до {due_text(item.due_at, tz)}"
    return line


async def enqueue_todo_view(
    session: AsyncSession,
    *,
    owner_user_id: int,
    chat_id: int,
    thread_id: int,
    timezone: str,
    key: str,
    role: str | None = None,
    intro: str = "",
) -> None:
    """One message with a ✅ per open todo.

    Without a role it is a new message; with the role of a sent one, that message is redrawn.
    """
    role = role or TODO_ROLE_PREFIX + uuid.uuid5(uuid.NAMESPACE_URL, f"{chat_id}:{key}").hex
    tz, now = ZoneInfo(timezone), datetime.now(UTC)
    items = await open_todos(session, owner_user_id)
    shown = [_line(n, item, tz, now) for n, item in enumerate(items[:TODO_LIMIT], start=1)]
    head = [intro.strip()[:_INTRO_CHARS], ""] if intro.strip() else []
    head.append(f"📋 Туду: {len(items)}" if items else "📋 Туду: всё сделано")

    def text() -> str:
        hidden = len(items) - len(shown)
        tail = [f"…и ещё {hidden}"] if hidden else []
        return "\n".join([*head, *shown, *tail])

    while shown and len(telegram_html(text())) > TELEGRAM_TEXT_LIMIT:
        shown.pop()
    buttons = [
        (f"✅ {number}", f"as:d:{item.id.hex}")
        for number, item in enumerate(items[: len(shown)], start=1)
    ]
    # Each render is newer than every earlier one, delivered or still queued.
    renders = await session.scalar(
        select(func.count())
        .select_from(TransactionalOutbox)
        .where(
            TransactionalOutbox.destination == "telegram",
            TransactionalOutbox.payload["projection_role"].astext == role,
        )
    )
    await enqueue_chat_notice(
        session,
        chat_id=chat_id,
        thread_id=thread_id,
        key=key,
        text=text(),
        projection_role=role,
        revision=int(renders or 0) + 1,
        callback_buttons=tuple(
            tuple(buttons[index : index + _BUTTONS_PER_ROW])
            for index in range(0, len(buttons), _BUTTONS_PER_ROW)
        ),
    )


async def complete_from_view(
    factory: async_sessionmaker[AsyncSession],
    *,
    item_id: uuid.UUID,
    owner_user_id: int,
    chat_id: int,
    thread_id: int,
    message_id: int,
    timezone: str,
    key: str,
) -> bool:
    """✅ under a todo list: close the todo and redraw that list."""
    async with factory.begin() as session:
        role = await session.scalar(
            select(TelegramMessageLink.message_role).where(
                TelegramMessageLink.chat_id == chat_id,
                TelegramMessageLink.message_thread_id == thread_id,
                TelegramMessageLink.message_id == message_id,
                TelegramMessageLink.message_role.startswith(TODO_ROLE_PREFIX),
            )
        )
        item = await lock_open_todo(session, owner_user_id, item_id)
        if item is not None:
            close_todo(item)
            await session.flush()
        if role is not None:
            # Also when it was closed elsewhere: this list is out of date.
            await enqueue_todo_view(
                session,
                owner_user_id=owner_user_id,
                chat_id=chat_id,
                thread_id=thread_id,
                timezone=timezone,
                key=key,
                role=role,
            )
        return item is not None
