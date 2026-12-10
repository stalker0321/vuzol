"""Behavioral tests for interpreter polling loop isolation and shutdown."""

import asyncio
import logging

import pytest

from vuzol.cli.interpreter import _poll, _run_with_background_loops


@pytest.mark.anyio
async def test_poll_logs_named_worker_event_and_continues_after_error(
    caplog: pytest.LogCaptureFixture,
) -> None:
    stop = asyncio.Event()
    calls = 0

    async def process_one() -> bool:
        nonlocal calls
        calls += 1
        if calls == 1:
            raise RuntimeError("transient boom")
        stop.set()
        return True

    with caplog.at_level(logging.ERROR, logger="vuzol.cli.interpreter"):
        await _poll(process_one, stop, 0.01, name="assistant")

    assert calls == 2
    assert len(caplog.records) == 1
    record = caplog.records[0]
    assert record.getMessage() == "assistant loop error"
    assert getattr(record, "event", None) == "assistant.loop_error"


@pytest.mark.anyio
async def test_run_with_background_loops_isolates_primary_error_and_drains_gracefully(
    caplog: pytest.LogCaptureFixture,
) -> None:
    stop = asyncio.Event()
    primary_calls = 0
    bg_finished = False

    async def primary() -> bool:
        nonlocal primary_calls
        primary_calls += 1
        if primary_calls == 1:
            raise RuntimeError("bad intake item")
        stop.set()
        return True

    async def bg_worker() -> bool:
        nonlocal bg_finished
        await asyncio.sleep(0.02)
        bg_finished = True
        return False

    bg_task = asyncio.create_task(_poll(bg_worker, stop, 0.01, name="monitor"))
    with caplog.at_level(logging.ERROR, logger="vuzol.cli.interpreter"):
        await _run_with_background_loops(
            primary,
            background=[bg_task],
            stop_event=stop,
            poll_interval_seconds=0.01,
        )

    assert primary_calls == 2
    assert bg_finished is True
    assert bg_task.done()
    assert not bg_task.cancelled()
    assert any(getattr(r, "event", None) == "interpreter.loop_error" for r in caplog.records)


@pytest.mark.anyio
async def test_run_with_background_loops_cancels_background_on_cancellation() -> None:
    stop = asyncio.Event()
    started = asyncio.Event()
    bg_cancelled = False

    async def primary() -> bool:
        await asyncio.sleep(10)
        return False

    async def bg_worker() -> None:
        nonlocal bg_cancelled
        started.set()
        try:
            await asyncio.sleep(10)
        except asyncio.CancelledError:
            bg_cancelled = True
            raise

    bg_task = asyncio.create_task(bg_worker())
    await started.wait()

    runner = asyncio.create_task(
        _run_with_background_loops(
            primary,
            background=[bg_task],
            stop_event=stop,
            poll_interval_seconds=0.01,
        )
    )
    await asyncio.sleep(0.01)
    runner.cancel()
    with pytest.raises(asyncio.CancelledError):
        await runner

    assert stop.is_set()
    assert bg_cancelled is True
    assert bg_task.done()


@pytest.mark.anyio
async def test_run_with_background_loops_handles_empty_background_list() -> None:
    stop = asyncio.Event()

    async def primary() -> bool:
        stop.set()
        return False

    await _run_with_background_loops(
        primary,
        background=[],
        stop_event=stop,
        poll_interval_seconds=0.01,
    )
    assert stop.is_set()
