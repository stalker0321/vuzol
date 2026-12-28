"""Behavioral tests for the dedicated personal-contour CLI runtime."""

import asyncio
import signal
from contextlib import asynccontextmanager
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest

import vuzol.cli.personal as personal_cli


@pytest.mark.anyio
async def test_run_personal_workers_starts_enabled_workers_and_drains(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    stop = asyncio.Event()
    calls: list[str] = []

    def make_worker(name: str) -> SimpleNamespace:
        async def process_one() -> bool:
            calls.append(name)
            if len(set(calls)) >= 3:
                stop.set()
            return False

        return SimpleNamespace(
            process_one=process_one,
            start_mail_watch=AsyncMock(),
            start_memory_review=AsyncMock(),
        )

    inbox_worker = make_worker("inbox")
    assistant_worker = make_worker("assistant")
    monitor_worker = make_worker("monitor")

    monkeypatch.setattr(personal_cli, "build_inbox_worker", lambda *_a, **_kw: inbox_worker)
    monkeypatch.setattr(personal_cli, "build_assistant_worker", lambda *_a, **_kw: assistant_worker)
    monkeypatch.setattr(personal_cli, "build_monitor_worker", lambda *_a, **_kw: monitor_worker)
    reader = SimpleNamespace(tick=AsyncMock(return_value=False), aclose=AsyncMock())
    monkeypatch.setattr(personal_cli, "build_browser_read_runner", lambda *_a, **_kw: reader)

    runtime = SimpleNamespace(
        settings=SimpleNamespace(
            interpretation=SimpleNamespace(poll_interval_seconds=0.01),
            inbox=SimpleNamespace(enabled=True),
            assistant=SimpleNamespace(enabled=True),
            monitor=SimpleNamespace(enabled=True),
        )
    )

    await personal_cli.run_personal_workers(
        runtime,  # type: ignore[arg-type]
        object(),  # type: ignore[arg-type]
        object(),  # type: ignore[arg-type]
        object(),  # type: ignore[arg-type]
        None,
        owner="host:1",
        stop_event=stop,
    )

    assert {"inbox", "assistant", "monitor"}.issubset(set(calls))
    assistant_worker.start_mail_watch.assert_awaited_once()
    assistant_worker.start_memory_review.assert_awaited_once()
    # Leads' page reads are claimed here, and a running one is given up on stop.
    reader.tick.assert_awaited()
    reader.aclose.assert_awaited_once()


@pytest.mark.anyio
async def test_run_personal_workers_idles_when_all_disabled() -> None:
    stop = asyncio.Event()
    stop.set()
    runtime = SimpleNamespace(
        settings=SimpleNamespace(
            interpretation=SimpleNamespace(poll_interval_seconds=0.01),
            inbox=SimpleNamespace(enabled=False),
            assistant=SimpleNamespace(enabled=False),
            monitor=SimpleNamespace(enabled=False),
        )
    )

    await personal_cli.run_personal_workers(
        runtime,  # type: ignore[arg-type]
        object(),  # type: ignore[arg-type]
        object(),  # type: ignore[arg-type]
        object(),  # type: ignore[arg-type]
        None,
        owner="host:1",
        stop_event=stop,
    )


@pytest.mark.anyio
async def test_run_personal_workers_cancels_started_tasks_on_startup_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    stop = asyncio.Event()
    started = asyncio.Event()
    inbox_cancelled = False

    async def blocked_inbox() -> bool:
        nonlocal inbox_cancelled
        started.set()
        try:
            await asyncio.sleep(10)
        except asyncio.CancelledError:
            inbox_cancelled = True
            raise
        return False

    async def failing_mail_watch() -> None:
        await started.wait()
        raise RuntimeError("mail watch failed")

    monkeypatch.setattr(
        personal_cli,
        "build_inbox_worker",
        lambda *_a, **_kw: SimpleNamespace(process_one=blocked_inbox),
    )
    monkeypatch.setattr(
        personal_cli,
        "build_assistant_worker",
        lambda *_a, **_kw: SimpleNamespace(
            process_one=AsyncMock(return_value=False),
            start_mail_watch=failing_mail_watch,
        ),
    )

    runtime = SimpleNamespace(
        settings=SimpleNamespace(
            interpretation=SimpleNamespace(poll_interval_seconds=0.01),
            inbox=SimpleNamespace(enabled=True),
            assistant=SimpleNamespace(enabled=True),
            monitor=SimpleNamespace(enabled=False),
        )
    )

    with pytest.raises(RuntimeError, match="mail watch failed"):
        await personal_cli.run_personal_workers(
            runtime,  # type: ignore[arg-type]
            object(),  # type: ignore[arg-type]
            object(),  # type: ignore[arg-type]
            object(),  # type: ignore[arg-type]
            None,
            owner="host:1",
            stop_event=stop,
        )

    assert stop.is_set()
    assert inbox_cancelled is True


@pytest.mark.anyio
async def test_personal_run_wires_preflight_transcriber_and_cleanup(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    profile = SimpleNamespace(id="openai-transcribe", credential_reference="file:t.key")
    runtime = SimpleNamespace(
        settings=SimpleNamespace(
            service_name="vuzol",
            log_level="INFO",
            secret_file_root=Path("/run/vuzol-secrets"),
            interpretation=SimpleNamespace(
                transcription_profile_id="openai-transcribe",
                transcription_timeout_seconds=30.0,
                poll_interval_seconds=0.01,
            ),
            inbox=SimpleNamespace(enabled=False),
            assistant=SimpleNamespace(enabled=False),
            monitor=SimpleNamespace(enabled=False),
        ),
        registries=SimpleNamespace(profiles=SimpleNamespace(items=lambda: (profile,))),
    )
    engine = SimpleNamespace(dispose=AsyncMock())
    transcriber_obj = object()
    called: list[str] = []

    @asynccontextmanager
    async def fake_bot(_token: str):
        yield object()

    async def fake_run_workers(*_args, stop_event: asyncio.Event, **_kwargs) -> None:
        called.append("workers")
        stop_event.set()

    monkeypatch.setattr(personal_cli, "get_runtime_configuration", lambda **_kw: runtime)
    monkeypatch.setattr(personal_cli, "configure_logging", MagicMock())
    monkeypatch.setattr(personal_cli, "ScopedSecretResolver", lambda **_kw: object())
    monkeypatch.setattr(
        personal_cli, "build_profile_transcriber", lambda *_a, **_kw: transcriber_obj
    )
    monkeypatch.setattr(personal_cli, "resolve_database_dsn", lambda _s: "dsn")
    monkeypatch.setattr(personal_cli, "create_engine", lambda *_a: engine)
    monkeypatch.setattr(personal_cli, "require_migration_head", AsyncMock())
    monkeypatch.setattr(personal_cli, "create_session_factory", lambda _e: object())
    monkeypatch.setattr(
        personal_cli,
        "resolve_bot_token",
        lambda _s: SimpleNamespace(get_secret_value=lambda: "bot-token"),
    )
    monkeypatch.setattr(personal_cli, "Bot", fake_bot)
    monkeypatch.setattr(personal_cli, "run_personal_workers", fake_run_workers)
    monkeypatch.setattr(signal, "signal", MagicMock())

    await personal_cli.run()

    assert called == ["workers"]
    engine.dispose.assert_awaited_once()
