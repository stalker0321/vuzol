"""Cache writes get a column of their own; usage rows survive the round trip."""

import uuid

import psycopg
import pytest
from alembic import command
from alembic.config import Config

from vuzol.config import get_settings

pytestmark = pytest.mark.postgresql
BEFORE = "a4c6e8f0b2d5"  # pragma: allowlist secret
REVISION = "b5d7f9a1c3e6"  # pragma: allowlist secret


def _column(connection):
    return connection.execute(
        "SELECT data_type, is_nullable FROM information_schema.columns "
        "WHERE table_name = 'usage_records' AND column_name = 'cache_creation_input_tokens'"
    ).fetchall()


def test_usage_cache_creation_migration_round_trip(postgres_dsn, monkeypatch):
    monkeypatch.setenv("VUZOL_DATABASE_DSN_REFERENCE", "env:VUZOL_DATABASE_DSN")
    monkeypatch.setenv("VUZOL_DATABASE_DSN", postgres_dsn)
    get_settings.cache_clear()
    config = Config("alembic.ini")
    dsn = postgres_dsn.replace("postgresql+psycopg://", "postgresql://")
    select = "SELECT cached_tokens, cache_creation_input_tokens FROM usage_records"
    try:
        command.upgrade(config, "head")
        command.downgrade(config, BEFORE)
        with psycopg.connect(dsn) as connection:
            assert _column(connection) == []
            connection.execute(
                "INSERT INTO usage_records (id, provider, profile_id, model, cached_tokens, "
                "duration_ms, outcome, cost_known, late_receipt) "
                "VALUES (%s, 'claude', 'a', 'm', 17484, 1, 'succeeded', true, false)",
                (uuid.uuid4(),),
            )
        for _ in range(2):
            command.upgrade(config, REVISION)
            with psycopg.connect(dsn) as connection:
                assert _column(connection) == [("bigint", "YES")]
                # Unknown, not zero: older calls never recorded it.
                assert connection.execute(select).fetchall() == [(17484, None)]
                connection.execute(
                    "UPDATE usage_records SET cache_creation_input_tokens = 3000000000"
                )
            command.downgrade(config, BEFORE)
            with psycopg.connect(dsn) as connection:
                assert _column(connection) == []
    finally:
        command.upgrade(config, "head")
        get_settings.cache_clear()
