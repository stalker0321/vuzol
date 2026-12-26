"""Detached runs that may call a model through their own proxy, and what they used.

Revision ID: d8f0b2c4e6a9
Revises: c6e8a0b2d4f7
"""

import sqlalchemy as sa
from alembic import op

revision = "d8f0b2c4e6a9"  # pragma: allowlist secret - migration identifier
down_revision = "c6e8a0b2d4f7"  # pragma: allowlist secret - migration identifier
branch_labels = None
depends_on = None

_TABLE = "detached_runs"
_BATCH = "ck_detached_runs_detached_run_batch"
_COUNTERS = (
    "batch_requests",
    "batch_input_tokens",
    "batch_output_tokens",
    "batch_unmetered",
)


def upgrade() -> None:
    op.add_column(_TABLE, sa.Column("batch_profile", sa.String(100)))
    op.add_column(_TABLE, sa.Column("max_requests", sa.Integer()))
    for name in _COUNTERS:
        op.add_column(_TABLE, sa.Column(name, sa.BigInteger(), nullable=False, server_default="0"))
    op.create_check_constraint(
        op.f(_BATCH),
        _TABLE,
        "CASE WHEN batch_profile IS NULL THEN max_requests IS NULL "
        "ELSE compute_target IS NULL AND max_requests IS NOT NULL "
        "AND max_requests BETWEEN 1 AND 50000 END",
    )


def downgrade() -> None:
    op.drop_constraint(op.f(_BATCH), _TABLE, type_="check")
    for name in (*reversed(_COUNTERS), "max_requests", "batch_profile"):
        op.drop_column(_TABLE, name)
