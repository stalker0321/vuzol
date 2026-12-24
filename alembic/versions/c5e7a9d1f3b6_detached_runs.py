"""Long jobs that run detached from any agent and report progress through a file.

Revision ID: c5e7a9d1f3b6
Revises: b3d5f7a9c2e4
"""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision = "c5e7a9d1f3b6"  # pragma: allowlist secret - migration identifier
down_revision = "b3d5f7a9c2e4"  # pragma: allowlist secret - migration identifier
branch_labels = None
depends_on = None


def _counter(name: str) -> sa.Column[int]:
    return sa.Column(name, sa.BigInteger(), nullable=False, server_default="0")


def upgrade() -> None:
    moment = sa.DateTime(timezone=True)
    op.create_table(
        "detached_runs",
        sa.Column("id", sa.UUID(), primary_key=True),
        sa.Column("project_id", sa.String(100), nullable=False),
        sa.Column("goal_id", sa.UUID(), nullable=False),
        sa.Column("owner_user_id", sa.BigInteger(), nullable=False),
        sa.Column("chat_id", sa.BigInteger(), nullable=False),
        sa.Column("thread_id", sa.BigInteger(), nullable=False),
        sa.Column("title", sa.String(200), nullable=False),
        sa.Column("command", postgresql.JSONB(), nullable=False),
        sa.Column("node", sa.String(31), nullable=False),
        sa.Column("container_name", sa.String(100), nullable=False),
        sa.Column("container_id", sa.String(64)),
        sa.Column("code_commit", sa.String(64), nullable=False),
        sa.Column("resumed_from_id", sa.UUID()),
        sa.Column("checkpoint_path", sa.String(500)),
        sa.Column("progress_path", sa.String(500), nullable=False),
        sa.Column("progress_digest", sa.String(64)),
        sa.Column("progress_note", sa.String(500)),
        sa.Column("state", sa.String(10), nullable=False),
        sa.Column("outcome", sa.String(10)),
        sa.Column("outcome_at", moment),
        sa.Column("outputs_collected_at", moment),
        sa.Column("stall_timeout_seconds", sa.Integer(), nullable=False),
        sa.Column("max_duration_seconds", sa.Integer(), nullable=False),
        _counter("done_count"),
        _counter("base_count"),
        sa.Column("total_count", sa.BigInteger()),
        _counter("error_count"),
        _counter("error_base_done"),
        _counter("error_base_count"),
        sa.Column("last_progress_at", moment),
        sa.Column("last_seen_at", moment),
        sa.Column("last_milestone_percent", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("card_message_id", sa.BigInteger()),
        sa.Column("card_revision", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("error_summary", sa.Text()),
        sa.Column("result_summary", sa.Text()),
        sa.Column("started_at", moment),
        sa.Column("finished_at", moment),
        sa.Column("created_at", moment, nullable=False, server_default=sa.func.now()),
        sa.Column("updated_at", moment, nullable=False, server_default=sa.func.now()),
        sa.ForeignKeyConstraint(
            ["resumed_from_id"],
            ["detached_runs.id"],
            name=op.f("fk_detached_runs_resumed_from_id_detached_runs"),
            ondelete="SET NULL",
        ),
        sa.CheckConstraint(
            "state IN ('queued', 'running', 'completed', 'stalled', 'failed', 'cancelled')",
            name=op.f("ck_detached_runs_detached_run_state"),
        ),
        sa.CheckConstraint(
            "outcome IS NULL OR outcome IN ('completed', 'stalled', 'failed', 'cancelled')",
            name=op.f("ck_detached_runs_detached_run_outcome"),
        ),
        sa.CheckConstraint(
            "stall_timeout_seconds > 0 AND max_duration_seconds > 0",
            name=op.f("ck_detached_runs_detached_run_limits"),
        ),
    )
    op.create_index("ix_detached_runs_recent", "detached_runs", ["project_id", "created_at"])
    # One writer of a project's /data/outputs at a time.
    op.create_index(
        "uq_detached_runs_active_project",
        "detached_runs",
        ["project_id"],
        unique=True,
        postgresql_where=sa.text("state IN ('queued', 'running')"),
    )


def downgrade() -> None:
    op.drop_table("detached_runs")
