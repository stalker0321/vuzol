# ruff: noqa: RUF001
"""The conversation keeps its slots, and a plan for a new project shows what became of it."""

from __future__ import annotations

import uuid
from collections.abc import AsyncIterator, Sequence
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock

import pytest

from vuzol.assistant import service
from vuzol.assistant.service import AssistantWorker, ProjectRef, _entry_view
from vuzol.config.settings import AssistantSettings
from vuzol.storage.models import AssistantEntry

START = datetime(2026, 12, 26, tzinfo=UTC)
NEW_PROJECT = {
    "project_id": "ua-vpn",
    "name": "UA VPN",
    "description": "VPN через Украину",
    "first_request": None,
}


@pytest.fixture
def anyio_backend() -> str:
    return "asyncio"


def entry(minute: int, role: str, body: str, **values: Any) -> AssistantEntry:
    return AssistantEntry(
        id=uuid.uuid4(),
        chat_id=1,
        message_thread_id=2,
        role=role,
        body=body,
        created_at=START + timedelta(minutes=minute),
        **{"dispatches": [], **values},
    )


def worker(*results: Sequence[AssistantEntry]) -> tuple[AssistantWorker, AsyncMock]:
    """A worker whose session answers its queries with ``results``, in order."""
    session = AsyncMock()
    session.scalars.side_effect = results

    @asynccontextmanager
    async def begin() -> AsyncIterator[AsyncMock]:
        yield session

    assistant = AssistantWorker(
        SimpleNamespace(begin=begin),  # type: ignore[arg-type]
        AssistantSettings(),
        model=AsyncMock(),
        projects=lambda: [ProjectRef("ua-vpn", "UA VPN")],
        submit=AsyncMock(),
        send=AsyncMock(),
        clear_buttons=AsyncMock(),
    )
    return assistant, session


@pytest.mark.anyio
async def test_mail_posts_come_on_top_of_twelve_conversation_entries() -> None:
    talk = [entry(i, ("owner", "assistant")[i % 2], f"реплика {i}") for i in range(20)]
    posts = [
        entry(30, "assistant", "📬 Из почты:\n• b"),
        entry(5, "assistant", "📬 Из почты:\n• a"),
    ]
    old_post = entry(-60, "assistant", "☀️ Доброе утро:\nстарый", telegram_message_id=500)
    question = entry(40, "owner", "добавь это", reply_to_message_id=500)
    assistant, session = worker([question, *reversed(talk)], posts, [old_post])

    earlier, latest = await assistant._history(session, question)

    assert latest == [question]
    said = [item.body for item in earlier if item.body.startswith("реплика")]
    assert said == [f"реплика {i}" for i in range(8, 20)]
    assert [item for item in earlier if item not in talk] == [old_post, posts[1], posts[0]]
    assert earlier == sorted(earlier, key=lambda item: item.created_at)


@pytest.mark.anyio
async def test_a_mail_post_does_not_split_the_owners_burst() -> None:
    first, second = entry(1, "owner", "раз"), entry(3, "owner", "два")
    post = entry(2, "assistant", "📬 Из почты:\n• a")
    assistant, session = worker([second, first], [post])
    earlier, latest = await assistant._history(session, second)
    assert (earlier, latest) == ([post], [first, second])


def test_a_plan_with_only_a_new_project_shows_it_and_its_status() -> None:
    stored = {**NEW_PROJECT, "state": "ready", "thread_id": 7, "user_id": 42}
    view = _entry_view(entry(0, "assistant", "Заведу", plan_status="sent", new_project=stored))
    assert view == {
        "role": "assistant",
        "text": "Заведу",
        "new_project": {
            "project_id": "ua-vpn",
            "name": "UA VPN",
            "description": "VPN через Украину",
            "state": "ready",
        },
        "plan_status": "sent",
    }
    assert "plan_status" not in _entry_view(entry(0, "owner", "привет"))


@pytest.mark.anyio
async def test_a_waiting_plan_closes_once_its_project_exists(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    schedule = AsyncMock()
    monkeypatch.setattr(service, "schedule", schedule)
    created = entry(
        0, "assistant", "a", plan_status="pending", new_project=NEW_PROJECT, telegram_message_id=9
    )
    other = entry(
        1,
        "assistant",
        "b",
        plan_status="pending",
        new_project={**NEW_PROJECT, "project_id": "marathon"},
    )
    plain = entry(2, "assistant", "c", plan_status="editing", dispatches=[{"project_id": "x"}])
    assistant, _ = worker([created, other, plain])

    await assistant._close_created_plans(
        entry(3, "owner", "?"), {"ua-vpn": ProjectRef("ua-vpn", "UA VPN")}
    )

    assert [p.plan_status for p in (created, other, plain)] == ["superseded", "pending", "editing"]
    schedule.assert_awaited_once()
    assert schedule.await_args is not None
    assert schedule.await_args.kwargs["payload"] == {"clear": 9, "chat_id": 1}
