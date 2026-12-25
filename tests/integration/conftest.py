import os
from collections.abc import Iterator

import psycopg
import pytest

DEFAULT_TEST_DSN = (
    "postgresql://vuzol:vuzol-local-only@127.0.0.1:5432/vuzol_test"  # pragma: allowlist secret
)

# A previously failed test may leak its engine with an idle-in-transaction connection,
# whose locks would block the reset. Wait for each backend to exit, so nothing it was
# committing can appear after the touched tables are chosen.
# Restrict termination to our role so cleanup needs no superuser privileges.
_TERMINATE_OTHER_SESSIONS = """
SELECT pg_terminate_backend(pid, 10000)
FROM pg_stat_activity
WHERE datname = current_database() AND pid <> pg_backend_pid()
  AND usename = current_user
"""

# A heap of zero bytes cannot hold a row, and any insert, even one rolled back, leaves
# pages behind. Read on every reset: migration tests drop and recreate tables.
_TOUCHED_TABLES = """
SELECT format('%I.%I', schemaname, tablename) FROM pg_tables
WHERE schemaname = 'public' AND tablename NOT IN ('alembic_version', 'inbox_categories')
  AND pg_relation_size(format('%I.%I', schemaname, tablename)::regclass) > 0
"""

_RESTART_SEQUENCES = """
SELECT setval(format('%I.%I', schemaname, sequencename)::regclass, start_value, false)
FROM pg_sequences WHERE schemaname = 'public' AND last_value IS NOT NULL
"""


def _reset(admin: psycopg.Connection) -> None:
    """Return the database to its migrated state.

    TRUNCATE must include every table that references a touched one, which is most of the
    schema and takes longer than most tests. One DELETE statement for all touched tables
    checks foreign keys only at its end, so their order does not matter. VACUUM then
    returns the heaps to zero bytes: dead rows would change the scan order of later tests.
    """
    admin.execute(_TERMINATE_OTHER_SESSIONS)
    if touched := [row[0] for row in admin.execute(_TOUCHED_TABLES)]:
        deletes = [f"d{n} AS (DELETE FROM {name})" for n, name in enumerate(touched)]  # noqa: S608
        admin.execute(f"WITH {', '.join(deletes)} SELECT 1")
        admin.execute(f"VACUUM (TRUNCATE, SKIP_DATABASE_STATS) {', '.join(touched)}")
    admin.execute(_RESTART_SEQUENCES)
    if admin.execute("SELECT 1 WHERE to_regclass('public.inbox_categories') IS NOT NULL").rowcount:
        admin.execute("DELETE FROM inbox_categories WHERE created_by = 'model'")


@pytest.fixture(scope="session")
def postgres_admin() -> Iterator[psycopg.Connection | None]:
    """One connection for all resets; None when the test database is unreachable."""
    dsn = os.getenv("VUZOL_TEST_DATABASE_DSN", DEFAULT_TEST_DSN)
    try:
        connection = psycopg.connect(dsn, connect_timeout=2, autocommit=True)
    except psycopg.OperationalError:
        yield None
        return
    with connection:
        yield connection


@pytest.fixture
def postgres_dsn(postgres_admin: psycopg.Connection | None) -> str:
    if postgres_admin is None:
        pytest.skip("real PostgreSQL test database is unavailable")
    dsn = os.getenv("VUZOL_TEST_DATABASE_DSN", DEFAULT_TEST_DSN)
    return dsn.replace("postgresql://", "postgresql+psycopg://", 1)


@pytest.fixture(autouse=True)
def clean_postgres(request: pytest.FixtureRequest) -> None:
    if request.node.get_closest_marker("postgresql") is None:
        return
    request.getfixturevalue("postgres_dsn")
    _reset(request.getfixturevalue("postgres_admin"))
