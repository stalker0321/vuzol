"""Concurrent lead lanes reconcile goals without deadlocking each other."""

from unittest.mock import AsyncMock, MagicMock

import pytest
from sqlalchemy.dialects import postgresql

from vuzol.leadership.worker import ProjectLeadWorker


@pytest.fixture
def anyio_backend():
    return "asyncio"


@pytest.mark.anyio
async def test_reconcile_locks_goals_in_order_and_skips_locked_ones():
    empty = MagicMock()
    empty.all.return_value = []
    empty.__iter__.return_value = iter([])
    session = AsyncMock()
    session.scalars.return_value = empty
    worker = ProjectLeadWorker(MagicMock(), owner="lane", model=MagicMock(), enabled=lambda: True)

    await worker._reconcile(session)

    queries = [
        str(call.args[0].compile(dialect=postgresql.dialect()))
        for call in session.scalars.await_args_list
    ]
    (queued,) = [query for query in queries if "project_task_queue" in query]
    assert "ORDER BY project_task_queue.project_id" in queued
    (goals,) = [query for query in queries if "FROM managed_goals" in query]
    assert "ORDER BY managed_goals.id" in goals
    assert goals.rstrip().endswith("FOR UPDATE SKIP LOCKED")
