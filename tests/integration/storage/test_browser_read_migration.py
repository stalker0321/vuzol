"""lead_jobs takes a second kind, keeps its input rules, and goes back without it."""

import asyncio
import uuid

import psycopg
import pytest
from alembic import command
from alembic.config import Config

from tests.integration.leadership.test_managed_goal_flow import _enable, _factory, _session
from vuzol.config.settings import get_settings

pytestmark = [pytest.mark.postgresql]
BEFORE = "d8f0b2c4e6a9"  # pragma: allowlist secret - migration identifier


def test_upgrade_downgrade_upgrade(postgres_dsn, monkeypatch):
    monkeypatch.setenv("VUZOL_DATABASE_DSN_REFERENCE", "env:VUZOL_DATABASE_DSN")
    monkeypatch.setenv("VUZOL_DATABASE_DSN", postgres_dsn)
    get_settings.cache_clear()
    config = Config("alembic.ini")
    dsn = postgres_dsn.replace("postgresql+psycopg://", "postgresql://")

    async def goal():
        # Alembic's env runs its own event loop, so only this setup is async.
        async with _factory(postgres_dsn) as factory:
            return await _enable(factory, await _session(factory))

    def insert(connection, goal_id, kind, question="q"):
        connection.execute(
            "INSERT INTO lead_jobs (id, goal_id, kind, input, pinned_commit, scope_revision) "
            "VALUES (%s, %s, %s, jsonb_build_object('question', %s::text), %s, 1)",
            (uuid.uuid4(), goal_id, kind, question, "a" * 40),
        )

    def refused(connection, *args):
        with pytest.raises(psycopg.errors.CheckViolation), connection.transaction():
            insert(connection, *args)

    try:
        command.upgrade(config, "head")
        goal_id = asyncio.run(goal())
        with psycopg.connect(dsn) as connection:
            insert(connection, goal_id, "research")
            insert(connection, goal_id, "browser_read")
            refused(connection, goal_id, "web")
            refused(connection, goal_id, "browser_read", "")
            refused(connection, goal_id, "browser_read", "q" * 2001)
        command.downgrade(config, BEFORE)
        with psycopg.connect(dsn) as connection:
            assert connection.execute("SELECT kind FROM lead_jobs").fetchall() == [("research",)]
            refused(connection, goal_id, "browser_read")
        command.upgrade(config, "head")
        with psycopg.connect(dsn) as connection:
            insert(connection, goal_id, "browser_read")
            assert connection.execute("SELECT count(*) FROM lead_jobs").fetchone() == (2,)
    finally:
        command.upgrade(config, "head")
        get_settings.cache_clear()
