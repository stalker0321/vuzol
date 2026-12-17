"""Assistant Markdown rendering, todo prompt guard, and MCP project creation."""

from __future__ import annotations

import uuid
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest

from vuzol.assistant.schemas import TURN_PROMPT
from vuzol.assistant.service import AssistantWorker, plan_html
from vuzol.config.settings import AssistantSettings


def test_plan_html_renders_markdown_without_raw_stars() -> None:
    html = plan_html(
        "Проверь `claude-a`:\n- **Первый** пункт и [ссылка](https://example.com)\n- Второй",
        [{"project_id": "vuzol", "request": "Сделай **пинг** через `haiku`"}],
        {"vuzol": "Vuzol"},
    )
    assert "**" not in html
    assert "<b>Первый</b>" in html
    assert "<code>claude-a</code>" in html
    assert '<a href="https://example.com">ссылка</a>' in html
    assert "• <b>Первый</b>" in html
    assert "<b>пинг</b>" in html and "<code>haiku</code>" in html


def test_turn_prompt_routes_todo_to_save_and_uses_standard_bullets() -> None:
    assert "запиши в ту ду" in TURN_PROMPT
    assert "NEVER in dispatches" in TURN_PROMPT
    assert 'bullets with "- "' in TURN_PROMPT


@pytest.mark.anyio
async def test_mcp_create_project_creates_entry_and_calls_setup(monkeypatch) -> None:
    entry_id = uuid.uuid4()
    added: list[object] = []

    session = MagicMock()
    session.get = AsyncMock(return_value=None)
    session.scalar = AsyncMock(return_value=SimpleNamespace(chat_id=-100, message_thread_id=10))
    session.add = lambda obj: added.append(obj)
    session.flush = AsyncMock()

    @asynccontextmanager
    async def begin():
        yield session

    factory = MagicMock()
    factory.begin = begin

    worker = AssistantWorker(
        factory,
        AssistantSettings(),
        model=MagicMock(),
        projects=list,
        submit=AsyncMock(),
        send=AsyncMock(),
        clear_buttons=AsyncMock(),
        create_topic=AsyncMock(return_value=777),
    )
    worker._create_project = AsyncMock()  # type: ignore[method-assign]
    say = AsyncMock()
    worker._say = say  # type: ignore[method-assign]

    await worker._mcp_create_project(
        {
            "entry_id": str(entry_id),
            "project_id": "new-app",
            "name": "Новое приложение",
            "description": "Тестовое описание",
            "first_request": "Сделай каркас",
            "user_id": 42,
            "source_name": "Gemini",
        }
    )

    assert len(added) == 1
    entry = added[0]
    assert entry.id == entry_id  # type: ignore[attr-defined]
    assert entry.chat_id == -100  # type: ignore[attr-defined]
    assert entry.message_thread_id == 10  # type: ignore[attr-defined]
    worker._create_project.assert_awaited_once()
