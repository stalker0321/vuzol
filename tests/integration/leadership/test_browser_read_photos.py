"""Screenshots of a finished browser_read job on their way to the project topic."""

import base64
import hashlib
import json
import logging

import httpx
import pytest
from sqlalchemy import func, select, update
from telegram.error import BadRequest, Forbidden, NetworkError, RetryAfter, TimedOut
from tests.fakes.telegram import FakeTelegramClient
from tests.integration.leadership.test_browser_read_jobs import broker, enqueue, wakeups
from tests.integration.leadership.test_managed_goal_flow import (
    CHAT,
    PROJECT,
    THREAD,
    _enable,
    _factory,
    _session,
)
from tests.unit.assistant.test_browser_read import JPEG, START, Browser, Model

from vuzol.leadership.jobs import claim_jobs, complete_job
from vuzol.leadership.persistence import LeadJob
from vuzol.storage.models import TopicMapping, TransactionalOutbox
from vuzol.storage.types import DeliveryStatus
from vuzol.telegram.browser_photos import BROWSER_PHOTO_ROLE
from vuzol.telegram.delivery import TelegramDeliveryService
from vuzol.telegram.projections import enqueue_chat_notice

pytestmark = [pytest.mark.postgresql, pytest.mark.anyio]
ENCODED = base64.b64encode(JPEG).decode()


@pytest.fixture
def anyio_backend():
    return "asyncio"


def shot(number):
    image = JPEG + bytes([number])
    return {
        "url": f"{START}/{number}",
        "title": f"Page {number}",
        "media_type": "image/jpeg",
        "bytes": len(image),
        "sha256": hashlib.sha256(image).hexdigest(),
        "jpeg_b64": base64.b64encode(image).decode(),
    }


async def photos(factory):
    async with factory() as session:
        return list(
            await session.scalars(
                select(TransactionalOutbox)
                .where(TransactionalOutbox.payload["role"].astext == BROWSER_PHOTO_ROLE)
                .order_by(TransactionalOutbox.available_at)
            )
        )


async def finish(factory, *shots, failure=None):
    """A claimed job completed with these screenshots; other Telegram rows are set aside."""
    goal_id = await _enable(factory, await _session(factory))
    job_id = await enqueue(factory, goal_id)
    async with factory.begin() as session:
        (claim,) = await claim_jobs(session, owner="personal", kind="browser_read")
    outcome = {"failure_reason": failure} if failure else {"result_text": "done"}
    async with factory.begin() as session:
        await session.execute(
            update(TransactionalOutbox)
            .where(TransactionalOutbox.destination.like("telegram%"))
            .values(status=DeliveryStatus.DELIVERED)
        )
        assert await complete_job(session, claim, **outcome, screenshots=list(shots))
    async with factory.begin() as session:
        assert not await complete_job(session, claim, **outcome, screenshots=list(shots))
    return job_id


def service(factory, client, **change):
    options = {
        "owner": "delivery",
        "lease_seconds": 60,
        "max_attempts": 2,
        "retry_min_seconds": 0.001,
        "retry_max_seconds": 0.001,
    }
    return TelegramDeliveryService(factory, client, **{**options, **change})


async def drain(delivery):
    count = 0
    while await delivery.deliver_one():
        count += 1
    return count


@pytest.mark.parametrize("steps", [0, 1, 3])
async def test_a_finished_read_queues_one_photo_per_screenshot(postgres_dsn, steps):
    async with _factory(postgres_dsn) as factory:
        goal_id = await _enable(factory, await _session(factory))
        job_id = await enqueue(factory, goal_id)

        async def finished():
            return bool(await wakeups(factory))

        turns = [{"step": {"action": "screenshot"}}] * steps + [{"answer": "Готово"}]
        await broker(factory, Browser(), Model(*turns), finished)
        rows = await photos(factory)
        assert [row.payload for row in rows] == [
            {
                "role": BROWSER_PHOTO_ROLE,
                "chat_id": CHAT,
                "message_thread_id": THREAD,
                "index": index,
            }
            for index in range(steps)
        ]
        assert {row.linked_entity_id for row in rows} <= {job_id}
        # No row of the queue, the lead's wakeup included, carries an image.
        async with factory() as session:
            payloads = list(await session.scalars(select(TransactionalOutbox.payload)))
        assert ENCODED not in json.dumps(payloads)
        assert len(await wakeups(factory)) == 1


async def test_a_failed_job_queues_no_photo(postgres_dsn):
    async with _factory(postgres_dsn) as factory:
        await finish(factory, shot(1), failure="browser_timeout")
        assert await photos(factory) == []
        assert len(await wakeups(factory)) == 1


async def test_photos_arrive_once_in_order_and_silently(postgres_dsn, caplog):
    caplog.set_level(logging.DEBUG)
    async with _factory(postgres_dsn) as factory:
        await finish(factory, shot(1), shot(2), shot(3))
        async with factory.begin() as session:
            session.add(
                TopicMapping(
                    chat_id=CHAT,
                    message_thread_id=THREAD,
                    topic_kind="project",
                    project_id=PROJECT,
                    default_workflow="code_change",
                )
            )
        client = FakeTelegramClient()
        delivery = service(factory, client)
        assert await drain(delivery) == 3
        assert [photo[:3] for photo in client.photos] == [
            (CHAT, THREAD, JPEG + bytes([number])) for number in (1, 2, 3)
        ]
        assert client.photos_silent == [True] * 3
        caption = client.photos[0][3]
        assert "Page 1" in caption and f"{START}/1" in caption and "Снимок 1/3" in caption
        assert await drain(delivery) == 0 and len(client.photos) == 3
        assert {row.status for row in await photos(factory)} == {DeliveryStatus.DELIVERED}
        assert ENCODED[:10] not in caplog.text


def no_connection():
    error = NetworkError("httpx.ConnectError")
    error.__cause__ = httpx.ConnectError("refused")
    return error


@pytest.mark.parametrize(
    ("failure", "status", "category"),
    [
        (RetryAfter(1), DeliveryStatus.PENDING, "retryafter"),
        (no_connection(), DeliveryStatus.PENDING, "networkerror"),
        # Telegram may have shown the photo: sending it again could post it twice.
        (TimedOut(), DeliveryStatus.AMBIGUOUS, None),
        (NetworkError("Bad Gateway"), DeliveryStatus.AMBIGUOUS, None),
        (BadRequest("PHOTO_INVALID_DIMENSIONS"), DeliveryStatus.DEAD_LETTER, "telegram_badrequest"),
        (Forbidden("kicked"), DeliveryStatus.DEAD_LETTER, "telegram_forbidden"),
    ],
)
async def test_a_failed_photo_never_holds_up_text(postgres_dsn, failure, status, category):
    async with _factory(postgres_dsn) as factory:
        await finish(factory, shot(1))
        client = FakeTelegramClient(fail=failure)
        delivery = service(factory, client, retry_min_seconds=0.2, retry_max_seconds=0.2)
        assert await delivery.deliver_one()
        (row,) = await photos(factory)
        assert row.status is status
        if category is not None:
            assert row.last_error_category == category
        client.fail = None
        async with factory.begin() as session:
            await enqueue_chat_notice(
                session, chat_id=CHAT, thread_id=THREAD, key="text", text="Обычный текст"
            )
            await session.execute(update(TransactionalOutbox).values(available_at=func.now()))
        await drain(delivery)
        assert [text for _, _, text in client.sent] == ["Обычный текст"]
        assert len(client.photos) == (1 if status is DeliveryStatus.PENDING else 0)


async def test_retries_without_a_connection_end_in_a_dead_letter(postgres_dsn):
    async with _factory(postgres_dsn) as factory:
        await finish(factory, shot(1))
        delivery = service(factory, FakeTelegramClient(fail=no_connection()))
        for _ in range(2):
            async with factory.begin() as session:
                await session.execute(update(TransactionalOutbox).values(available_at=func.now()))
            assert await delivery.deliver_one()
        (row,) = await photos(factory)
        assert (row.status, row.attempt_count) == (DeliveryStatus.DEAD_LETTER, 2)


@pytest.mark.parametrize(
    "stored",
    [
        None,
        [],
        [{}],
        ["text"],
        [{**shot(1), "jpeg_b64": "%%%"}],
        [{**shot(1), "sha256": "0" * 64}],
    ],
)
async def test_a_missing_or_changed_image_is_not_sent(postgres_dsn, stored):
    async with _factory(postgres_dsn) as factory:
        job_id = await finish(factory, shot(1))
        async with factory.begin() as session:
            await session.execute(
                update(LeadJob).where(LeadJob.id == job_id).values(screenshots=stored)
            )
        client = FakeTelegramClient()
        assert await drain(service(factory, client)) == 1
        assert client.photos == []
        (row,) = await photos(factory)
        assert row.status is DeliveryStatus.DEAD_LETTER
        assert row.last_error_category == "browser_photo_invalid"
