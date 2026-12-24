"""External billed compute as detached runs that wait for the owner's approval.

Revision ID: d7f9b1c3e5a8
Revises: c5e7a9d1f3b6
"""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision = "d7f9b1c3e5a8"  # pragma: allowlist secret - migration identifier
down_revision = "c5e7a9d1f3b6"  # pragma: allowlist secret - migration identifier
branch_labels = None
depends_on = None

_TABLE = "detached_runs"
_STATE = "ck_detached_runs_detached_run_state"
_COMPUTE = "ck_detached_runs_detached_run_compute"
_APPROVAL = "ck_detached_runs_detached_run_approval"


def upgrade() -> None:
    for column in (
        sa.Column("compute_target", sa.String(31)),
        sa.Column("compute_spec", postgresql.JSONB()),
        sa.Column("compute_rate_micro_usd", sa.Integer()),
        sa.Column("max_spend_usd", sa.Numeric(10, 2)),
        sa.Column("spent_usd", sa.Numeric(12, 6)),
        sa.Column("approved_by_user_id", sa.BigInteger()),
        sa.Column("approved_at", sa.DateTime(timezone=True)),
        sa.Column("artifacts", postgresql.JSONB()),
    ):
        op.add_column(_TABLE, column)
    op.alter_column(_TABLE, "code_commit", existing_type=sa.String(64), nullable=True)
    op.drop_constraint(op.f(_STATE), _TABLE, type_="check")
    op.create_check_constraint(
        op.f(_STATE),
        _TABLE,
        "state IN ('proposed', 'queued', 'running', 'completed', 'stalled', 'failed', 'cancelled')",
    )
    op.create_check_constraint(
        op.f(_COMPUTE),
        _TABLE,
        "CASE WHEN compute_target IS NULL "
        "THEN compute_spec IS NULL AND code_commit IS NOT NULL AND state <> 'proposed' "
        "ELSE compute_spec IS NOT NULL AND compute_rate_micro_usd > 0 "
        "AND compute_rate_micro_usd IS NOT NULL "
        "AND max_spend_usd > 0 AND max_spend_usd IS NOT NULL END",
    )
    op.create_check_constraint(
        op.f(_APPROVAL),
        _TABLE,
        "compute_target IS NULL OR state IN ('proposed', 'cancelled') "
        "OR (approved_at IS NOT NULL AND approved_by_user_id IS NOT DISTINCT FROM owner_user_id)",
    )
    op.create_index(
        "uq_detached_runs_proposed_project",
        _TABLE,
        ["project_id"],
        unique=True,
        postgresql_where=sa.text("state = 'proposed'"),
    )


def downgrade() -> None:
    # The older schema cannot tell an external job from a container; its rows must go.
    op.execute("DELETE FROM detached_runs WHERE compute_target IS NOT NULL")
    op.drop_index("uq_detached_runs_proposed_project", table_name=_TABLE)
    for name in (_APPROVAL, _COMPUTE, _STATE):
        op.drop_constraint(op.f(name), _TABLE, type_="check")
    op.create_check_constraint(
        op.f(_STATE),
        _TABLE,
        "state IN ('queued', 'running', 'completed', 'stalled', 'failed', 'cancelled')",
    )
    op.alter_column(_TABLE, "code_commit", existing_type=sa.String(64), nullable=False)
    for column in (
        "artifacts",
        "approved_at",
        "approved_by_user_id",
        "spent_usd",
        "max_spend_usd",
        "compute_rate_micro_usd",
        "compute_spec",
        "compute_target",
    ):
        op.drop_column(_TABLE, column)
