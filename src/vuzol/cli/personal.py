"""Dedicated runtime for personal-contour workers (inbox, assistant, monitor).

Keeping these loops out of the intake interpreter container isolates the owner's
Google OAuth token, inbox/search keys, and external web/MCP traffic from the
project-intake interpreter credentials.
"""

from __future__ import annotations

import asyncio
import os
import signal
import socket
from contextlib import suppress

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from telegram import Bot

from vuzol.cli.interpreter import (
    _drain_loops,
    _poll,
    build_assistant_worker,
    build_inbox_worker,
    build_monitor_worker,
    build_profile_transcriber,
)
from vuzol.config import RuntimeConfiguration, ScopedSecretResolver, get_runtime_configuration
from vuzol.interpretation.adapters import OpenAICompatibleTranscriber
from vuzol.observability import configure_logging, get_logger
from vuzol.storage import create_engine, create_session_factory, resolve_database_dsn
from vuzol.storage.migration_preflight import require_migration_head
from vuzol.telegram.adapter import resolve_bot_token

_MONITOR_POLL_INTERVAL_SECONDS = 60.0


async def run_personal_workers(
    runtime: RuntimeConfiguration,
    resolver: ScopedSecretResolver,
    factory: async_sessionmaker[AsyncSession],
    bot: Bot,
    transcriber: OpenAICompatibleTranscriber | None,
    *,
    owner: str,
    stop_event: asyncio.Event,
) -> None:
    """Start enabled personal workers and wait until ``stop_event`` fires."""

    settings = runtime.settings
    interval = settings.interpretation.poll_interval_seconds
    loops: list[asyncio.Task[None]] = []
    abnormal = False
    try:
        if settings.inbox.enabled:
            inbox = build_inbox_worker(runtime, resolver, factory, bot, transcriber, owner)
            loops.append(
                asyncio.create_task(
                    _poll(inbox.process_one, stop_event, interval, name="inbox"),
                    name="vuzol-inbox-loop",
                )
            )
        if settings.assistant.enabled:
            assistant = build_assistant_worker(runtime, resolver, factory, bot, transcriber, owner)
            await assistant.start_mail_watch()
            loops.append(
                asyncio.create_task(
                    _poll(assistant.process_one, stop_event, interval, name="assistant"),
                    name="vuzol-assistant-loop",
                )
            )
        if settings.monitor.enabled:
            monitor = build_monitor_worker(runtime, resolver, factory, bot)
            loops.append(
                asyncio.create_task(
                    _poll(
                        monitor.process_one,
                        stop_event,
                        _MONITOR_POLL_INTERVAL_SECONDS,
                        name="monitor",
                    ),
                    name="vuzol-monitor-loop",
                )
            )
        if not loops:
            get_logger(__name__).info(
                "Personal runtime has no enabled workers; idling until stop",
                extra={"event": "personal.idle"},
            )
        await stop_event.wait()
    except BaseException:
        abnormal = True
        raise
    finally:
        await _drain_loops(loops, stop_event, cancel=abnormal)


async def run() -> None:
    runtime = get_runtime_configuration(validate_profile_credentials=False)
    settings = runtime.settings
    configure_logging(service=f"{settings.service_name}-personal", level=settings.log_level)
    resolver = ScopedSecretResolver(
        access_policy={
            profile.credential_reference: frozenset({f"profile:{profile.id}"})
            for profile in runtime.registries.profiles.items()
            if profile.credential_reference is not None
        },
        secret_file_root=settings.secret_file_root,
    )
    interpretation = settings.interpretation
    transcriber = None
    if interpretation.transcription_profile_id is not None:
        transcriber = build_profile_transcriber(
            runtime.registries,
            resolver,
            profile_id=interpretation.transcription_profile_id,
            timeout_seconds=interpretation.transcription_timeout_seconds,
        )
    engine = create_engine(settings, resolve_database_dsn(settings))
    stop_event = asyncio.Event()

    def request_stop(signum: int, _frame: object) -> None:
        get_logger(__name__).info(
            "Personal runtime stop requested",
            extra={"event": "personal.stop_requested", "signal": signum},
        )
        stop_event.set()

    signal.signal(signal.SIGTERM, request_stop)
    signal.signal(signal.SIGINT, request_stop)
    owner = f"{socket.gethostname()}:{os.getpid()}"
    try:
        await require_migration_head(engine)
        factory = create_session_factory(engine)
        async with Bot(resolve_bot_token(settings).get_secret_value()) as bot:
            await run_personal_workers(
                runtime,
                resolver,
                factory,
                bot,
                transcriber,
                owner=owner,
                stop_event=stop_event,
            )
    finally:
        with suppress(Exception):
            await engine.dispose()


def main() -> None:
    asyncio.run(run())


if __name__ == "__main__":
    main()
