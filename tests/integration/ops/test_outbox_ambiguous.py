"""Listing and resolving ambiguous outbox items through the real CLI transaction."""

import asyncio
import json
import logging
import uuid
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace

import pytest
from pydantic import SecretStr
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from tests.integration.storage.helpers import storage

from vuzol.cli import outbox_replay
from vuzol.config import Settings
from vuzol.ops.outbox_replay import (
    AmbiguousResolution,
    AmbiguousResolutionError,
    resolve_ambiguous_item,
)
from vuzol.storage.models import Event, TransactionalOutbox
from vuzol.storage.types import DeliveryStatus

pytestmark = [pytest.mark.postgresql, pytest.mark.anyio]
Factory = async_sessionmaker[AsyncSession]


@pytest.fixture
def anyio_backend() -> str:
    return "asyncio"


@pytest.fixture
async def factory(postgres_dsn: str, monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[Factory]:
    engine, sessions = storage(postgres_dsn)
    runtime = SimpleNamespace(settings=Settings(environment="test"))
    monkeypatch.setattr(outbox_replay, "get_runtime_configuration", lambda **_: runtime)
    monkeypatch.setattr(outbox_replay, "resolve_database_dsn", lambda _: SecretStr(postgres_dsn))
    monkeypatch.setattr(outbox_replay, "configure_logging", lambda **_: None)
    yield sessions
    await engine.dispose()


async def _add(
    factory: Factory,
    status: DeliveryStatus = DeliveryStatus.AMBIGUOUS,
    *,
    destination: str = "telegram",
) -> uuid.UUID:
    ambiguous = status is DeliveryStatus.AMBIGUOUS
    async with factory.begin() as session:
        row = TransactionalOutbox(
            destination=destination,
            operation_type="send_message",
            linked_entity_type="chat_notice",
            linked_entity_id=uuid.uuid4(),
            idempotency_key=uuid.uuid4().hex,
            payload={"html": "private words"},
            status=status,
            attempt_count=2,
            last_error_category="ambiguous_external_outcome" if ambiguous else None,
            last_error_ambiguous=ambiguous,
            created_at=datetime.now(UTC) - timedelta(days=2, hours=1),
        )
        session.add(row)
        await session.flush()
        return row.id


async def _row(factory: Factory, item_id: uuid.UUID) -> TransactionalOutbox:
    async with factory() as session:
        row = await session.get(TransactionalOutbox, item_id)
        assert row is not None
        return row


async def _events(factory: Factory) -> list[Event]:
    async with factory() as session:
        return list(await session.scalars(select(Event)))


async def _cli(*argv: str) -> int:
    return await outbox_replay._run(outbox_replay._parse_args(list(argv)))


async def test_listing_shows_only_ambiguous_rows_without_their_payload(
    factory: Factory, capsys: pytest.CaptureFixture[str]
) -> None:
    item = await _add(factory)
    other = await _add(factory, destination="project_lead")
    for status in DeliveryStatus:
        if status is not DeliveryStatus.AMBIGUOUS:
            await _add(factory, status)

    assert await _cli("--list-ambiguous") == 0
    text = capsys.readouterr().out
    assert "selected=2" in text and str(item) in text and str(other) in text
    assert "age=2d1h\tattempts=2\tcategory=ambiguous_external_outcome" in text
    assert "private words" not in text

    assert await _cli("--list-ambiguous", "--destination", "telegram", "--json") == 0
    report = json.loads(capsys.readouterr().out)
    assert [entry["item_id"] for entry in report["items"]] == [str(item)]
    assert report["items"][0]["age_seconds"] >= 2 * 86_400


async def test_a_dry_run_changes_nothing(factory: Factory) -> None:
    item = await _add(factory)
    assert await _cli("--resolve-ambiguous", str(item), "--as", "delivered") == 0
    assert (await _row(factory, item)).status is DeliveryStatus.AMBIGUOUS
    assert await _events(factory) == []


async def test_marking_delivered_closes_the_row_and_records_who_did_it(
    factory: Factory, capsys: pytest.CaptureFixture[str], caplog: pytest.LogCaptureFixture
) -> None:
    item = await _add(factory)
    untouched = await _add(factory)
    caplog.set_level(logging.INFO)
    args = ("--resolve-ambiguous", str(item), "--as", "delivered", "--apply")
    assert await _cli(*args, "--json") == 0
    assert json.loads(capsys.readouterr().out)["resolved"] is True

    row = await _row(factory, item)
    assert row.status is DeliveryStatus.DELIVERED
    assert row.delivered_at is not None and row.last_error_ambiguous is False
    assert (await _row(factory, untouched)).status is DeliveryStatus.AMBIGUOUS
    [event] = await _events(factory)
    assert (event.entity_type, event.entity_id) == ("transactional_outbox", item)
    assert event.event_type == "ops.outbox.ambiguous_resolved"
    assert (event.previous_state, event.new_state) == ("ambiguous", "delivered")
    assert event.actor_type == "operator" and "@" in (event.actor_id or "")
    [record] = [
        r for r in caplog.records if getattr(r, "event", "") == "ops.outbox.ambiguous_resolved"
    ]
    assert record.__dict__["item_id"] == str(item)
    assert record.__dict__["resolution"] == "delivered"

    # The second attempt finds a settled row.
    assert await _cli(*args) == 1
    assert "is delivered, not ambiguous" in capsys.readouterr().err
    assert len(await _events(factory)) == 1


async def test_a_dead_lettered_item_can_be_replayed(factory: Factory) -> None:
    item = await _add(factory)
    assert await _cli("--resolve-ambiguous", str(item), "--as", "dead_letter", "--apply") == 0
    row = await _row(factory, item)
    assert row.status is DeliveryStatus.DEAD_LETTER and row.delivered_at is None
    assert await _cli("--item-id", str(item), "--apply") == 0
    row = await _row(factory, item)
    assert row.status is DeliveryStatus.PENDING and row.attempt_count == 0


@pytest.mark.parametrize("status", [s for s in DeliveryStatus if s is not DeliveryStatus.AMBIGUOUS])
async def test_any_other_state_is_refused(
    factory: Factory, status: DeliveryStatus, capsys: pytest.CaptureFixture[str]
) -> None:
    item = await _add(factory, status)
    assert await _cli("--resolve-ambiguous", str(item), "--as", "delivered", "--apply") == 1
    assert f"is {status.value}, not ambiguous" in capsys.readouterr().err
    assert (await _row(factory, item)).status is status
    assert await _events(factory) == []


async def test_a_missing_item_is_refused(
    factory: Factory, capsys: pytest.CaptureFixture[str]
) -> None:
    missing = str(uuid.uuid4())
    assert await _cli("--resolve-ambiguous", missing, "--as", "delivered", "--apply") == 1
    assert "does not exist" in capsys.readouterr().err


async def test_the_row_lock_lets_only_one_of_two_operators_win(factory: Factory) -> None:
    item = await _add(factory)

    async def resolve(resolution: AmbiguousResolution) -> None:
        async with factory.begin() as session:
            await resolve_ambiguous_item(
                session, item_id=item, resolution=resolution, operator="second", apply=True
            )

    async with factory.begin() as session:
        await resolve_ambiguous_item(
            session,
            item_id=item,
            resolution=AmbiguousResolution.DELIVERED,
            operator="first",
            apply=True,
        )
        second = asyncio.create_task(resolve(AmbiguousResolution.DEAD_LETTER))
        await asyncio.sleep(0.3)
        assert not second.done()  # Waits for the lock instead of reading the old state.
    with pytest.raises(AmbiguousResolutionError, match="is delivered"):
        await second
    assert (await _row(factory, item)).status is DeliveryStatus.DELIVERED
    assert [event.actor_id for event in await _events(factory)] == ["first"]
