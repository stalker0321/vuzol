"""Unit tests for inbox comment-with-forward question detection and answering."""
# ruff: noqa: RUF001

from __future__ import annotations

import json
import uuid
from types import SimpleNamespace
from typing import cast
from unittest.mock import AsyncMock, MagicMock

import pytest

from vuzol.inbox.schemas import Answer, Lookup
from vuzol.inbox.service import InboxWorker, _comment_question
from vuzol.storage.models import InboxItem


@pytest.fixture
def anyio_backend() -> str:
    return "asyncio"


@pytest.mark.parametrize(
    "comment,model_q,expected",
    [
        ("заведется на моей 4060 8гб?", None, "заведется на моей 4060 8гб?"),
        (
            "о, слушай збс моделька. а на чем такое можно запустить? и какие трейд оффы",
            None,
            "о, слушай збс моделька. а на чем такое можно запустить? и какие трейд оффы",
        ),
        (
            "посмотри плюсы и минусы для локального запуска",
            None,
            "посмотри плюсы и минусы для локального запуска",
        ),
        ("почитать на выходных", None, None),
        ("", None, None),
        ("почитать", "стоит ли читать?", "стоит ли читать?"),
    ],
)
def test_comment_question_fallback(comment: str, model_q: str | None, expected: str | None) -> None:
    assert _comment_question(comment, model_q) == expected


def _record() -> SimpleNamespace:
    return SimpleNamespace(
        id=uuid.uuid4(),
        kind="repo",
        title="Pathogenic",
        summary="",
        tags=[],
        fields={},
        event_start=None,
        event_end=None,
        created_at=None,
        evidence="",
        answers=[],
    )


def _worker(factory: MagicMock, model: MagicMock) -> InboxWorker:
    return InboxWorker(
        factory,
        MagicMock(timezone="UTC"),
        model=model,
        send=AsyncMock(),
        download=AsyncMock(),
        search=MagicMock(),
    )


@pytest.mark.anyio
async def test_queued_answer_excludes_conversation(monkeypatch: pytest.MonkeyPatch) -> None:
    item = _record()
    factory = MagicMock()
    factory.return_value.__aenter__.return_value.get = AsyncMock(return_value=item)
    worker = _worker(factory, MagicMock())
    answer = AsyncMock()
    monkeypatch.setattr(worker, "_answer", answer)

    await worker._answer_op(
        {
            "item_ids": [str(item.id)],
            "question": "стоит ли?",
            "chat_id": 1,
            "reply_to": 2,
            "batch_id": "batch",
        }
    )

    answer.assert_awaited_once_with(
        [item], "стоит ли?", 1, reply_to=2, key="batch", include_conversation=False
    )


@pytest.mark.anyio
async def test_answer_without_conversation(monkeypatch: pytest.MonkeyPatch) -> None:
    factory = MagicMock()
    factory.begin.return_value.__aenter__.return_value.get = AsyncMock(return_value=None)
    model = MagicMock()
    model.ask = AsyncMock(side_effect=[Lookup(), Answer(text="ok")])
    worker = _worker(factory, model)
    conversation = AsyncMock(
        return_value=[{"role": "owner", "time": "2026-01-01T00:00:00+00:00", "text": "earlier"}]
    )
    monkeypatch.setattr(worker, "_conversation", conversation)
    monkeypatch.setattr(worker, "_enqueue", AsyncMock())

    await worker._answer(
        [cast(InboxItem, _record())],
        "стоит ли?",
        1,
        reply_to=2,
        key="batch",
        include_conversation=False,
    )

    conversation.assert_not_awaited()
    payloads = [json.loads(call.kwargs["user"]) for call in model.ask.await_args_list]
    assert [payload["conversation"] for payload in payloads] == [[], []]
