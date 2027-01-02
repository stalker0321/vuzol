"""Unit tests verifying lead question answers edit the original Telegram message in place."""

from __future__ import annotations

import uuid
from types import SimpleNamespace
from typing import Any, cast
from unittest.mock import AsyncMock, MagicMock

import pytest

from vuzol.telegram.delivery import DeliveryAction, _prepare_notice


@pytest.mark.anyio
async def test_answered_question_notice_edits_existing_lq_message_in_place() -> None:
    role = f"lq:{uuid.uuid4().hex}:16"
    existing_link = SimpleNamespace(
        id=uuid.uuid4(),
        message_id=2727,
        projection_revision=16,
    )
    session = MagicMock()
    session.scalar = AsyncMock(side_effect=[None, existing_link])

    item = cast(
        Any,
        SimpleNamespace(
            payload={
                "role": "chat_notice",
                "projection_role": role,
                "revision": 17,
                "callback_buttons": (),
                "chat_id": -1003950752781,
                "message_thread_id": 2286,
                "html": "<b>ANSWER ACCEPTED</b>",
            }
        ),
    )

    prepared = await _prepare_notice(session, item)

    assert prepared.action is DeliveryAction.EDIT_STATUS
    assert prepared.message_id == 2727
    assert prepared.link_id == existing_link.id
    assert prepared.revision == 17
    assert prepared.callback_buttons == ()
    assert prepared.message_role == role
