"""Assistant reports transcription failures instead of silently dropping voice messages."""

from __future__ import annotations

import uuid
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from vuzol.assistant import service as assistant_service
from vuzol.assistant.service import AssistantWorker
from vuzol.config.settings import AssistantSettings
from vuzol.interpretation.ports import TranscriptionUnavailable
from vuzol.storage.models import AssistantEntry


@pytest.fixture
def anyio_backend() -> str:
    return "asyncio"


@pytest.mark.anyio
async def test_hear_reports_transcription_failure_and_skips_llm(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    entry_id = uuid.uuid4()
    entry = SimpleNamespace(
        id=entry_id,
        chat_id=-1003950752781,
        message_thread_id=1038,
        telegram_message_id=42,
        body="",
    )

    class _Session:
        async def get(self, model: object, key: object, **_kwargs: object) -> object | None:
            return entry if model is AssistantEntry and key == entry_id else None

    class _Factory:
        @asynccontextmanager
        async def begin(self):
            yield _Session()

        __call__ = begin

    scheduled: list[dict[str, object]] = []

    async def _fake_schedule(_session: object, **kwargs: object) -> None:
        scheduled.append(kwargs)

    monkeypatch.setattr(assistant_service, "schedule", _fake_schedule)
    model = SimpleNamespace(ask=AsyncMock())
    svc = AssistantWorker(
        _Factory(),  # type: ignore[arg-type]
        AssistantSettings(
            enabled=True,
            profile_id="test",
            chat_id=-1003950752781,
            message_thread_id=1038,
        ),
        model=model,  # type: ignore[arg-type]
        projects=lambda: (),
        submit=AsyncMock(),
        send=AsyncMock(),
        clear_buttons=AsyncMock(),
        download=AsyncMock(return_value=b"ogg-bytes"),
        transcribe=AsyncMock(side_effect=TranscriptionUnavailable("HTTPStatusError")),
    )

    await svc._turn(
        {
            "entry_id": str(entry_id),
            "user_id": 720205109,
            "voice": {"file_id": "abc", "mime": "audio/ogg"},
        },
        final=False,
    )

    assert entry.body == "[голосовое не удалось расшифровать]"
    assert len(scheduled) == 1
    assert scheduled[0]["operation"] == "reply"
    assert scheduled[0]["key"] == f"assistant:heard-failed:{entry_id}"
    payload = scheduled[0]["payload"]
    assert isinstance(payload, dict)
    assert "Не удалось расшифровать голосовое" in str(payload["html"])  # noqa: RUF001
    assert payload["reply_to"] == 42
    assert payload["buttons"] == []
    model.ask.assert_not_awaited()
