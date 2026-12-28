"""Operator tooling for dead-lettered and ambiguous outbox work.

Dead-lettered pipeline items are user requests that failed permanently after
exhausting their retry budget. This module powers the read-only review and the
explicit requeue action behind ``vuzol-outbox-replay`` so operators no longer
need raw ``psql`` access to recover them.

An ambiguous item is one whose external outcome is unknown, so it is never retried by
itself. An operator who has looked at the destination settles it here, one at a time.
"""

import uuid
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum

from sqlalchemy import func, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from vuzol.storage.models import Event, TransactionalOutbox
from vuzol.storage.types import DeliveryStatus


@dataclass(frozen=True)
class DeadLetterItem:
    item_id: uuid.UUID
    destination: str
    operation_type: str
    linked_entity_type: str
    linked_entity_id: uuid.UUID
    attempt_count: int
    error_category: str | None
    created_at: datetime


class AmbiguousResolution(StrEnum):
    DELIVERED = "delivered"
    DEAD_LETTER = "dead_letter"


class AmbiguousResolutionError(Exception):
    """The item is missing or is not ambiguous (any more); nothing was changed."""


@dataclass(frozen=True)
class AmbiguousItem:
    item_id: uuid.UUID
    destination: str
    operation_type: str
    attempt_count: int
    error_category: str | None
    created_at: datetime
    age_seconds: int


async def list_dead_letter_items(
    session: AsyncSession,
    *,
    destinations: frozenset[str] | None = None,
    item_ids: tuple[uuid.UUID, ...] = (),
) -> tuple[DeadLetterItem, ...]:
    """Return dead-lettered outbox items, oldest first, optionally filtered."""

    statement = (
        select(TransactionalOutbox)
        .where(TransactionalOutbox.status == DeliveryStatus.DEAD_LETTER)
        .order_by(TransactionalOutbox.created_at, TransactionalOutbox.id)
    )
    if destinations is not None:
        if not destinations:
            return ()
        statement = statement.where(TransactionalOutbox.destination.in_(sorted(destinations)))
    if item_ids:
        statement = statement.where(TransactionalOutbox.id.in_(item_ids))
    rows = (await session.scalars(statement)).all()
    return tuple(
        DeadLetterItem(
            item_id=row.id,
            destination=row.destination,
            operation_type=row.operation_type,
            linked_entity_type=row.linked_entity_type,
            linked_entity_id=row.linked_entity_id,
            attempt_count=row.attempt_count,
            error_category=row.last_error_category,
            created_at=row.created_at,
        )
        for row in rows
    )


async def requeue_dead_letter_items(
    session: AsyncSession,
    *,
    items: tuple[DeadLetterItem, ...],
) -> int:
    """Requeue dead-lettered items with a fresh attempt budget.

    The attempt counter resets to zero because the operator explicitly decided
    to retry; without the reset the next transient failure would immediately
    dead-letter again. ``last_error_category`` is preserved until the next
    outcome overwrites it.
    """

    ids = [item.item_id for item in items]
    if not ids:
        return 0
    result = await session.execute(
        update(TransactionalOutbox)
        .where(
            TransactionalOutbox.id.in_(ids),
            TransactionalOutbox.status == DeliveryStatus.DEAD_LETTER,
        )
        .values(
            status=DeliveryStatus.PENDING,
            attempt_count=0,
            available_at=func.now(),
            last_error_ambiguous=False,
            lease_owner=None,
            lease_expires_at=None,
        )
    )
    return int(getattr(result, "rowcount", 0) or 0)


def _ambiguous_item(row: TransactionalOutbox, now: datetime) -> AmbiguousItem:
    return AmbiguousItem(
        item_id=row.id,
        destination=row.destination,
        operation_type=row.operation_type,
        attempt_count=row.attempt_count,
        error_category=row.last_error_category,
        created_at=row.created_at,
        age_seconds=max(int((now - row.created_at).total_seconds()), 0),
    )


async def list_ambiguous_items(
    session: AsyncSession,
    *,
    destinations: frozenset[str] | None = None,
    item_ids: tuple[uuid.UUID, ...] = (),
) -> tuple[AmbiguousItem, ...]:
    """Return items with an unknown outcome, oldest first; payloads stay private."""

    statement = (
        select(TransactionalOutbox)
        .where(TransactionalOutbox.status == DeliveryStatus.AMBIGUOUS)
        .order_by(TransactionalOutbox.created_at, TransactionalOutbox.id)
    )
    if destinations is not None:
        statement = statement.where(TransactionalOutbox.destination.in_(sorted(destinations)))
    if item_ids:
        statement = statement.where(TransactionalOutbox.id.in_(item_ids))
    now = (await session.execute(select(func.now()))).scalar_one()
    return tuple(_ambiguous_item(row, now) for row in await session.scalars(statement))


async def resolve_ambiguous_item(
    session: AsyncSession,
    *,
    item_id: uuid.UUID,
    resolution: AmbiguousResolution,
    operator: str,
    apply: bool,
) -> AmbiguousItem:
    """Settle one ambiguous item under a row lock and record who did it.

    ``delivered`` only closes the row: it sends nothing, including any further parts of the
    message. ``dead_letter`` hands the row to the replay, which may send it a second time.
    Without ``apply`` the item is only checked. The caller owns the transaction.
    """

    row = await session.scalar(
        select(TransactionalOutbox)
        .where(TransactionalOutbox.id == item_id)
        .with_for_update()
        .execution_options(populate_existing=True)
    )
    if row is None:
        raise AmbiguousResolutionError(f"outbox item {item_id} does not exist")
    if row.status is not DeliveryStatus.AMBIGUOUS:
        raise AmbiguousResolutionError(f"outbox item {item_id} is {row.status}, not ambiguous")
    now = (await session.execute(select(func.now()))).scalar_one()
    item = _ambiguous_item(row, now)
    if not apply:
        return item
    row.status = DeliveryStatus(resolution.value)
    row.last_error_ambiguous = False
    row.lease_owner = None
    row.lease_expires_at = None
    if resolution is AmbiguousResolution.DELIVERED:
        row.delivered_at = now
    session.add(
        Event(
            entity_type="transactional_outbox",
            entity_id=row.id,
            event_type="ops.outbox.ambiguous_resolved",
            actor_type="operator",
            actor_id=operator[:200],
            previous_state=DeliveryStatus.AMBIGUOUS.value,
            new_state=resolution.value,
            payload={
                "destination": item.destination,
                "operation_type": item.operation_type,
                "attempt_count": item.attempt_count,
                "error_category": item.error_category,
            },
        )
    )
    await session.flush()
    return item
