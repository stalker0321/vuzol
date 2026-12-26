"""Tagged notes become open todos; the migration survives a round trip."""

import uuid

import psycopg
import pytest
from alembic import command
from alembic.config import Config

from vuzol.config import get_settings

pytestmark = pytest.mark.postgresql
BEFORE = "e9a1c3d5f7b2"  # pragma: allowlist secret
REVISION = "a4c6e8f0b2d5"  # pragma: allowlist secret
COLUMNS = {"todo_state", "due_at", "done_at", "todo_important"}


def _columns(connection):
    rows = connection.execute(
        "SELECT column_name FROM information_schema.columns WHERE table_name = 'inbox_items'"
    )
    return {row[0] for row in rows} & COLUMNS


def test_inbox_todos_migration_round_trip(postgres_dsn, monkeypatch):
    monkeypatch.setenv("VUZOL_DATABASE_DSN_REFERENCE", "env:VUZOL_DATABASE_DSN")
    monkeypatch.setenv("VUZOL_DATABASE_DSN", postgres_dsn)
    get_settings.cache_clear()
    config = Config("alembic.ini")
    dsn = postgres_dsn.replace("postgresql+psycopg://", "postgresql://")
    cases = [
        ("Купить лампу", '["todo"]', False, "open"),
        ("Записаться к врачу", '["здоровье", "туду"]', False, "open"),
        ("Из MCP", '["TODO"]', False, "open"),
        ("ДР Маши", '["todo"]', False, None),
        ("Правило: ДР на 09:00", '["туду"]', False, None),
        ("Просто заметка", '["идея"]', False, None),
        ("Без тегов", "[]", False, None),
        ("Удалённое", '["todo"]', True, None),
    ]
    expected = [(state, None, None, False) for *_, state in cases]
    select = "SELECT todo_state, due_at, done_at, todo_important FROM inbox_items ORDER BY ordinal"
    try:
        command.upgrade(config, "head")
        command.downgrade(config, BEFORE)
        with psycopg.connect(dsn) as connection:
            assert _columns(connection) == set()
            for ordinal, (title, tags, removed, _) in enumerate(cases):
                connection.execute(
                    "INSERT INTO inbox_items (id, owner_user_id, chat_id, ordinal, kind, title, "
                    "summary, tags, fields, evidence, answers, removed_at) VALUES "
                    "(%s, 1, 1, %s, 'note', %s, '', %s, '{}', '', '[]', "
                    "CASE WHEN %s THEN now() END)",
                    (uuid.uuid4(), ordinal, title, tags, removed),
                )
        command.upgrade(config, REVISION)
        with psycopg.connect(dsn) as connection:
            assert _columns(connection) == COLUMNS
            assert connection.execute(select).fetchall() == expected
            with pytest.raises(psycopg.errors.CheckViolation), connection.transaction():
                connection.execute("UPDATE inbox_items SET todo_state = 'later'")
            with pytest.raises(psycopg.errors.NotNullViolation), connection.transaction():
                connection.execute("UPDATE inbox_items SET todo_important = NULL")
        command.downgrade(config, BEFORE)
        with psycopg.connect(dsn) as connection:
            assert _columns(connection) == set()
            (left,) = connection.execute("SELECT count(*) FROM inbox_items").fetchone()
            assert left == len(cases)
        command.upgrade(config, REVISION)
        with psycopg.connect(dsn) as connection:
            assert connection.execute(select).fetchall() == expected
    finally:
        command.upgrade(config, "head")
        get_settings.cache_clear()
