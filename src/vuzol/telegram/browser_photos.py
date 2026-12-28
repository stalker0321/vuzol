"""Screenshots of a finished ``browser_read`` job, as photos in its project's topic.

An outbox row only names the job and the picture: the image stays in ``lead_jobs`` and is read
when it is sent, so neither the queue nor a log ever carries it.
"""

from __future__ import annotations

import base64
import hashlib
import uuid
from datetime import timedelta
from html import escape
from typing import Any

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from vuzol.execution.secret_patterns import redact_text
from vuzol.leadership.persistence import LeadJob
from vuzol.storage.models import ProjectDiscussionSession, TransactionalOutbox

BROWSER_PHOTO_ROLE = "browser_read_photo"
# Telegram allows 1024 characters in a caption.
_TITLE_CHARS = 150
_URL_CHARS = 300


async def enqueue_browser_photos(
    session: AsyncSession, job: LeadJob, *, discussion_session_id: uuid.UUID, count: int
) -> None:
    """One row per picture, in the transaction that finishes the job."""
    topic = await session.get(ProjectDiscussionSession, discussion_session_id)
    if topic is None:
        return
    for index in range(count):
        session.add(
            TransactionalOutbox(
                destination="telegram",
                operation_type="send_message",
                linked_entity_type="lead_job",
                linked_entity_id=job.id,
                idempotency_key=f"lead:job:{job.id}:photo:{index}",
                # Rows of one transaction share their creation time; this keeps the order.
                available_at=func.now() + timedelta(milliseconds=index),
                payload={
                    "role": BROWSER_PHOTO_ROLE,
                    "chat_id": topic.chat_id,
                    "message_thread_id": topic.message_thread_id,
                    "index": index,
                },
            )
        )


async def load_browser_photo(session: AsyncSession, item: TransactionalOutbox) -> tuple[bytes, str]:
    """The picture and its HTML caption; ``ValueError`` if the row does not match a stored one."""
    index = item.payload.get("index")
    shots = await session.scalar(
        select(LeadJob.screenshots).where(
            LeadJob.id == item.linked_entity_id,
            LeadJob.kind == "browser_read",
            LeadJob.state == "succeeded",
        )
    )
    if type(index) is not int or not shots or not 0 <= index < len(shots):
        raise ValueError("no such screenshot")
    shot = shots[index]
    if not isinstance(shot, dict):
        raise ValueError("screenshot is not an object")
    image = base64.b64decode(str(shot.get("jpeg_b64") or ""), validate=True)
    if not image or hashlib.sha256(image).hexdigest() != shot.get("sha256"):
        raise ValueError("screenshot differs from its hash")
    return image, photo_caption(shot, index + 1, len(shots))


def photo_caption(shot: dict[str, Any], number: int, total: int) -> str:
    lines = [
        _line(shot.get("title"), _TITLE_CHARS),
        _line(shot.get("url"), _URL_CHARS),
        f"Снимок {number}/{total} из браузера только для чтения. Содержимое страницы не проверено.",
    ]
    return "\n".join(escape(line, quote=False) for line in lines if line)


def _line(value: object, limit: int) -> str:
    """A stranger's text on one line: no secrets, control or direction-changing characters."""
    text = redact_text(value) if isinstance(value, str) else ""
    text = " ".join("".join(c if c.isprintable() else " " for c in text).split())
    return text if len(text) <= limit else text[: limit - 1] + "…"
