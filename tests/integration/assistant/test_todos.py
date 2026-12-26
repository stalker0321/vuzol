"""Todos: added, checked off and listed from the assistant topic, never twice."""

from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from sqlalchemy import select
from telegram import CallbackQuery, Update

from tests.integration.assistant.test_assistant import (
    BOT,
    FakeModel,
    admit,
    drain,
    press,
    topic,
    worker_for,
)
from tests.integration.leadership.test_managed_goal_flow import CHAT, OWNER, _factory
from vuzol.assistant.schemas import NewTodo, Note, TodoUpdate, Turn
from vuzol.leadership.access import ProjectAccess
from vuzol.mcp.context import create_assistant_note
from vuzol.storage.models import AssistantEntry, InboxItem, TelegramMessageLink, TransactionalOutbox

pytestmark = [pytest.mark.postgresql, pytest.mark.anyio]


@pytest.fixture
def anyio_backend():
    return "asyncio"


def todo(title, *, owner=OWNER, **values):
    values = {"todo_state": "open", "tags": ["todo"], **values}
    return InboxItem(owner_user_id=owner, chat_id=owner, kind="note", title=title, **values)


async def save(factory, *items):
    async with factory.begin() as session:
        session.add_all(items)
    return items


async def items(factory):
    async with factory() as session:
        rows = await session.scalars(select(InboxItem).order_by(InboxItem.created_at))
        return {item.title: item for item in rows}


async def views(factory, prefix="td:"):
    """Every render of a view, as it waits for the Telegram delivery."""
    async with factory() as session:
        rows = await session.scalars(
            select(TransactionalOutbox)
            .where(TransactionalOutbox.destination == "telegram")
            .order_by(TransactionalOutbox.created_at)
        )
        return [r.payload for r in rows if r.payload.get("projection_role", "").startswith(prefix)]


async def deliver(factory, view, message_id):
    async with factory.begin() as session:
        session.add(
            TelegramMessageLink(
                chat_id=view["chat_id"],
                message_thread_id=view["message_thread_id"],
                message_id=message_id,
                message_role=view["projection_role"],
                projection_revision=view["revision"],
            )
        )


async def test_the_model_sees_todos_and_adds_completes_and_updates_them(postgres_dsn):
    due = datetime(2027, 1, 5, 22, 59, tzinfo=UTC)
    async with _factory(postgres_dsn) as factory:
        lamp, visa, old, *_ = await save(
            factory,
            todo("Купить лампу", created_at=datetime.now(UTC) - timedelta(days=3, hours=1)),
            todo("Продлить визу", todo_important=True, due_at=due),
            todo("Старое дело"),
            todo("Сделано", todo_state="done"),
            todo("Удалено", removed_at=datetime.now(UTC)),
            todo("Чужое", owner=OWNER + 1),
            todo("Заметка", todo_state=None),
        )
        await admit(factory, topic(1, "лампу купил, визу до завтра, старое убери, добавь хлеб"))
        model = FakeModel(
            Turn(
                reply="Готово.",
                complete_todos=[str(lamp.id), "нет такого"],
                update_todos=[
                    TodoUpdate(id=str(visa.id), clear_due_at=True, todo_important=False),
                    TodoUpdate(id=str(old.id), drop=True),
                ],
                add_todos=[
                    NewTodo(title="Купить хлеб", due_at=due, todo_important=True),
                    NewTodo(title="купить хлеба!"),
                ],
                save=[Note(kind="note", title="Визу продлить", tags=["туду"])],
            )
        )
        worker, telegram, _ = worker_for(factory, model)
        await drain(worker)

        seen = model.calls[0]["todos"]
        assert [t["title"] for t in seen] == ["Продлить визу", "Купить лампу", "Старое дело"]
        assert seen[0] == {
            "id": str(visa.id),
            "title": "Продлить визу",
            "due_at": "2027-01-05T23:59+01:00",
            "todo_important": True,
            "age_days": 0,
        }
        assert seen[1]["age_days"] == 3 and seen[1]["due_at"] is None
        saved = await items(factory)
        assert saved["Купить лампу"].todo_state == "done" and saved["Купить лампу"].done_at
        assert saved["Старое дело"].todo_state == "dropped" and not saved["Старое дело"].done_at
        assert saved["Продлить визу"].due_at is None and not saved["Продлить визу"].todo_important
        bread = saved["Купить хлеб"]
        assert (bread.todo_state, bread.due_at, bread.todo_important) == ("open", due, True)
        assert not {"купить хлеба!", "Визу продлить"} & set(saved)
        (message,) = telegram.sent
        for line in (
            "✅ Сделано: Купить лампу",
            "⚠️ Этого дела уже нет в туду.",
            "🗑 Убрал из туду: Старое дело",
            "☑️ В туду: ❗ Купить хлеб — до 05.01",
            "⚠️ Уже есть в туду: Купить хлеб",
            "⚠️ Уже есть в туду: Продлить визу",
        ):
            assert line in message["html"]


async def test_a_rename_may_not_double_another_open_todo(postgres_dsn):
    async with _factory(postgres_dsn) as factory:
        lamp, _ = await save(factory, todo("Купить лампу"), todo("Купить хлеб"))
        await admit(factory, topic(1, "переименуй"))
        change = TodoUpdate(id=str(lamp.id), title="Купить хлеба")
        worker, telegram, _ = worker_for(
            factory, FakeModel(Turn(reply="Ок", update_todos=[change]))
        )
        await drain(worker)
        assert "Уже есть в туду: Купить хлеб" in telegram.sent[0]["html"]
        assert "Купить лампу" in await items(factory)


async def test_the_list_is_one_message_redrawn_in_place(postgres_dsn, monkeypatch):
    answer = AsyncMock()
    monkeypatch.setattr(CallbackQuery, "answer", answer)
    async with _factory(postgres_dsn) as factory:
        lamp, visa, alien = await save(
            factory,
            todo("Купить лампу"),
            todo("Продлить визу <b>", todo_important=True, due_at=datetime(2026, 1, 1, tzinfo=UTC)),
            todo("Чужое", owner=OWNER + 1),
        )
        await admit(factory, topic(1, "Покажи туду"))
        async with factory() as session:
            assert await session.scalar(select(AssistantEntry.id)) is None  # No model turn.
        (view,) = await views(factory)
        assert "📋 Туду: 2" in view["html"] and "Чужое" not in view["html"]
        assert "1. ❗ Продлить визу &lt;b&gt; — ⏳ до 01.01 01:00" in view["html"]
        assert view["callback_buttons"] == [
            [["✅ 1", f"as:d:{visa.id.hex}"], ["✅ 2", f"as:d:{lamp.id.hex}"]]
        ]
        await deliver(factory, view, 9001)

        # The second press finds the todo closed; another owner's todo cannot be closed.
        await admit(
            factory, press(2, "d", lamp.id), press(3, "d", lamp.id), press(4, "d", alien.id)
        )
        assert [call.kwargs["text"] for call in answer.await_args_list] == [
            "✅ Сделано",
            "Уже закрыто",
            "Уже закрыто",
        ]
        saved = await items(factory)
        assert saved["Купить лампу"].todo_state == "done"
        assert saved["Чужое"].todo_state == "open"
        renders = await views(factory)
        assert {r["projection_role"] for r in renders} == {view["projection_role"]}
        assert [r["revision"] for r in renders] == [1, 2, 3, 4]
        assert "лампу" not in renders[1]["html"]

        # Asked again, the list is a new message at the bottom of the topic.
        await admit(factory, topic(5, "/todo"))
        latest = (await views(factory))[-1]
        assert latest["projection_role"] != view["projection_role"] and latest["revision"] == 1


async def test_a_long_list_fits_one_message(postgres_dsn):
    async with _factory(postgres_dsn) as factory:
        await save(factory, *(todo(f"Дело {n} " + "&" * 250) for n in range(35)))
        await admit(factory, topic(1, "туду"))
        (view,) = await views(factory)
        assert len(view["html"]) <= 4096
        count = sum(len(row) for row in view["callback_buttons"])
        assert 0 < count <= 30 and f"…и ещё {35 - count}" in view["html"]


@pytest.mark.parametrize("reply", ["Вот **список**.", "Длинный ответ. " * 40])
async def test_the_model_can_show_the_list(postgres_dsn, reply):
    async with _factory(postgres_dsn) as factory:
        await save(factory, todo("Купить лампу"))
        await admit(factory, topic(1, "что там у меня по делам?"))
        worker, telegram, _ = worker_for(factory, FakeModel(Turn(reply=reply, show_todos=True)))
        await drain(worker)
        (view,) = await views(factory)
        short = reply.startswith("Вот")
        assert ("Вот список." in view["html"]) is short
        assert len(telegram.sent) == (0 if short else 1)
        async with factory() as session:
            answer = await session.scalar(
                select(AssistantEntry).where(AssistantEntry.role == "assistant")
            )
        assert answer.body == reply


async def test_mcp_refuses_a_near_identical_open_todo(postgres_dsn):
    async with _factory(postgres_dsn) as factory:
        application = SimpleNamespace(
            factory=factory,
            runtime=SimpleNamespace(settings=SimpleNamespace(allowed_user_ids=(OWNER,))),
        )
        access = ProjectAccess(user_id=OWNER, allow_submit=True)

        async def note(title, tags=("todo",)):
            return await create_assistant_note(
                application, access, title=title, summary="", tags=list(tags)
            )

        await note("Купить лампу")
        with pytest.raises(ValueError, match="todo_already_open: Купить лампу"):
            await note("купить лампу.", ["TODO"])
        await note("Купить лампу", ["дом"])  # An ordinary note is no todo.
        await note("ДР Маши")
        async with factory.begin() as session:
            rows = list(await session.scalars(select(InboxItem).order_by(InboxItem.created_at)))
            assert [row.todo_state for row in rows] == ["open", None, None]
            rows[0].todo_state = "done"
        await note("Купить лампу")  # The first one is done: it may be needed again.


async def test_a_button_pressed_by_a_stranger_changes_nothing(postgres_dsn, monkeypatch):
    monkeypatch.setattr(CallbackQuery, "answer", AsyncMock())
    async with _factory(postgres_dsn) as factory:
        (lamp,) = await save(factory, todo("Купить лампу"))
        data = press(1, "d", lamp.id).to_dict()
        data["callback_query"]["from"]["id"] = OWNER + 5
        assert data["callback_query"]["message"]["chat"]["id"] == CHAT
        await admit(factory, Update.de_json(data, BOT))
        assert (await items(factory))["Купить лампу"].todo_state == "open"
