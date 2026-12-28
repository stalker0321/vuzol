"""Dry-run by default: replay dead letters, list and resolve ambiguous outbox items."""

from __future__ import annotations

import argparse
import asyncio
import getpass
import json
import os
import socket
import sys
import uuid

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from vuzol.config import get_runtime_configuration
from vuzol.observability import configure_logging, get_logger
from vuzol.ops.outbox_replay import (
    AmbiguousItem,
    AmbiguousResolution,
    AmbiguousResolutionError,
    DeadLetterItem,
    list_ambiguous_items,
    list_dead_letter_items,
    requeue_dead_letter_items,
    resolve_ambiguous_item,
)
from vuzol.storage import create_engine, create_session_factory, resolve_database_dsn


def main(argv: list[str] | None = None) -> None:
    args = _parse_args(argv)
    raise SystemExit(asyncio.run(_run(args)))


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Review dead-lettered outbox items and requeue them for a fresh retry budget. "
            "Items with an unknown delivery outcome are listed with --list-ambiguous and "
            "settled one at a time with --resolve-ambiguous. "
            "Default mode is dry-run; pass --apply to mutate state."
        )
    )
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument(
        "--dry-run",
        action="store_true",
        default=True,
        help="List eligible items without requeueing (default)",
    )
    mode.add_argument(
        "--apply",
        action="store_true",
        help="Requeue the selected dead-lettered items, or resolve the ambiguous one",
    )
    ambiguous = parser.add_mutually_exclusive_group()
    ambiguous.add_argument(
        "--list-ambiguous",
        action="store_true",
        help="List items whose delivery outcome is unknown (read-only)",
    )
    ambiguous.add_argument(
        "--resolve-ambiguous",
        type=uuid.UUID,
        metavar="UUID",
        help="Settle this ambiguous item as --as says; check the destination first",
    )
    parser.add_argument(
        "--as",
        dest="resolution",
        type=AmbiguousResolution,
        choices=tuple(AmbiguousResolution),
        help=(
            "delivered: it arrived, close it without sending; "
            "dead_letter: it did not, make it eligible for replay"
        ),
    )
    parser.add_argument(
        "--destination",
        action="append",
        default=[],
        metavar="NAME",
        help="Only consider items with this destination (repeatable)",
    )
    parser.add_argument(
        "--item-id",
        action="append",
        default=[],
        metavar="UUID",
        help="Only consider this outbox item id (repeatable)",
    )
    parser.add_argument(
        "--json",
        action="store_true",
        help="Emit the report as JSON on stdout",
    )
    args = parser.parse_args(argv)
    if (args.resolve_ambiguous is None) != (args.resolution is None):
        parser.error("--resolve-ambiguous and --as go together")
    if args.list_ambiguous and args.apply:
        parser.error("--list-ambiguous is read-only; use --resolve-ambiguous with --apply")
    if args.resolve_ambiguous is not None and (args.destination or args.item_id):
        parser.error("--resolve-ambiguous takes no --destination or --item-id")
    return args


def _selected_items(
    args: argparse.Namespace,
) -> tuple[frozenset[str] | None, tuple[uuid.UUID, ...]]:
    destinations = frozenset(args.destination) if args.destination else None
    try:
        item_ids = tuple(uuid.UUID(value) for value in args.item_id)
    except ValueError as error:
        raise SystemExit(f"invalid --item-id: {error}") from error
    return destinations, item_ids


def _report_payload(
    *, mode: str, selected: tuple[DeadLetterItem, ...], requeued: int
) -> dict[str, object]:
    return {
        "mode": mode,
        "selected_count": len(selected),
        "requeued_count": requeued,
        "items": [
            {
                "item_id": str(item.item_id),
                "destination": item.destination,
                "operation_type": item.operation_type,
                "linked_entity_type": item.linked_entity_type,
                "linked_entity_id": str(item.linked_entity_id),
                "attempt_count": item.attempt_count,
                "error_category": item.error_category,
                "created_at": item.created_at.isoformat(),
            }
            for item in selected
        ],
    }


def _operator() -> str:
    try:
        user = getpass.getuser()
    except (KeyError, OSError):  # A container user without a passwd entry.
        user = f"uid{os.getuid()}"
    return f"{user}@{socket.gethostname()}"


def _age(seconds: int) -> str:
    days, rest = divmod(seconds, 86_400)
    hours, rest = divmod(rest, 3_600)
    return f"{days}d{hours}h" if days else f"{hours}h{rest // 60}m"


def _ambiguous_payload(item: AmbiguousItem) -> dict[str, object]:
    return {
        "item_id": str(item.item_id),
        "destination": item.destination,
        "operation_type": item.operation_type,
        "attempt_count": item.attempt_count,
        "error_category": item.error_category,
        "created_at": item.created_at.isoformat(),
        "age_seconds": item.age_seconds,
    }


def _ambiguous_line(item: AmbiguousItem) -> str:
    return (
        f"{item.item_id}\t{item.destination}\t{item.operation_type}\t"
        f"age={_age(item.age_seconds)}\tattempts={item.attempt_count}\t"
        f"category={item.error_category}"
    )


async def _list_ambiguous(
    factory: async_sessionmaker[AsyncSession], args: argparse.Namespace
) -> int:
    destinations, item_ids = _selected_items(args)
    async with factory() as session:
        items = await list_ambiguous_items(session, destinations=destinations, item_ids=item_ids)
    if args.json:
        payload = {
            "mode": "list_ambiguous",
            "selected_count": len(items),
            "items": [_ambiguous_payload(item) for item in items],
        }
        json.dump(payload, sys.stdout, indent=2, sort_keys=True)
        sys.stdout.write("\n")
    else:
        print(f"mode=list_ambiguous selected={len(items)}")
        for item in items:
            print(_ambiguous_line(item))
    return 0


async def _resolve_ambiguous(
    factory: async_sessionmaker[AsyncSession], args: argparse.Namespace
) -> int:
    resolution: AmbiguousResolution = args.resolution
    operator = _operator()
    mode = "apply" if args.apply else "dry_run"
    logger = get_logger(__name__)
    audit = {
        "mode": mode,
        "item_id": str(args.resolve_ambiguous),
        "resolution": resolution.value,
        "operator": operator,
    }
    try:
        async with factory.begin() as session:
            item = await resolve_ambiguous_item(
                session,
                item_id=args.resolve_ambiguous,
                resolution=resolution,
                operator=operator,
                apply=args.apply,
            )
    except AmbiguousResolutionError as error:
        logger.warning(
            "ambiguous outbox item not resolved",
            extra={"event": "ops.outbox.ambiguous_refused", **audit, "reason": str(error)},
        )
        print(f"refused: {error}", file=sys.stderr)
        return 1
    logger.info(
        "ambiguous outbox item resolved" if args.apply else "ambiguous outbox item checked",
        extra={
            "event": "ops.outbox.ambiguous_resolved"
            if args.apply
            else "ops.outbox.ambiguous_checked",
            **audit,
            "destination": item.destination,
            "attempt_count": item.attempt_count,
            "error_category": item.error_category,
        },
    )
    if args.json:
        payload = {
            "mode": mode,
            "resolution": resolution.value,
            "resolved": bool(args.apply),
            "item": _ambiguous_payload(item),
        }
        json.dump(payload, sys.stdout, indent=2, sort_keys=True)
        sys.stdout.write("\n")
    else:
        print(f"mode={mode} resolution={resolution.value} resolved={int(args.apply)}")
        print(_ambiguous_line(item))
    return 0


async def _run(args: argparse.Namespace) -> int:
    runtime = get_runtime_configuration(validate_profile_credentials=False)
    settings = runtime.settings
    configure_logging(service=f"{settings.service_name}-outbox-replay", level=settings.log_level)
    destinations, item_ids = _selected_items(args)
    engine = create_engine(settings, resolve_database_dsn(settings))
    factory = create_session_factory(engine)
    try:
        if args.list_ambiguous:
            return await _list_ambiguous(factory, args)
        if args.resolve_ambiguous is not None:
            return await _resolve_ambiguous(factory, args)
        async with factory.begin() as session:
            selected = await list_dead_letter_items(
                session,
                destinations=destinations,
                item_ids=item_ids,
            )
            if args.apply:
                requeued = await requeue_dead_letter_items(session, items=selected)
            else:
                requeued = 0
    finally:
        await engine.dispose()

    logger = get_logger(__name__)
    logger.info(
        "dead-letter replay finished",
        extra={
            "event": "ops.outbox_replay.finished",
            "mode": "apply" if args.apply else "dry_run",
            "selected_count": len(selected),
            "requeued_count": requeued,
        },
    )
    if args.json:
        payload = _report_payload(
            mode="apply" if args.apply else "dry_run",
            selected=selected,
            requeued=requeued,
        )
        json.dump(payload, sys.stdout, indent=2, sort_keys=True)
        sys.stdout.write("\n")
    else:
        print(
            f"mode={'apply' if args.apply else 'dry_run'} "
            f"selected={len(selected)} requeued={requeued}"
        )
        for item in selected:
            print(
                f"{item.item_id}\t{item.destination}\t{item.operation_type}\t"
                f"attempts={item.attempt_count}\tcategory={item.error_category}\t"
                f"{item.created_at.isoformat()}"
            )
    return 0


if __name__ == "__main__":
    main()
