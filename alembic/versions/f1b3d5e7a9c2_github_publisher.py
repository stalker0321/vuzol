"""GitHub private repository publisher requests and linked project remotes.

Revision ID: f1b3d5e7a9c2
Revises: e0a2c4d6f8b1
"""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision = "f1b3d5e7a9c2"  # pragma: allowlist secret - migration identifier
down_revision = "e0a2c4d6f8b1"  # pragma: allowlist secret - migration identifier
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "github_repo_requests",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True),
        sa.Column("project_id", sa.String(100), nullable=False),
        sa.Column("goal_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("owner_user_id", sa.BigInteger(), nullable=False),
        sa.Column("chat_id", sa.BigInteger(), nullable=False),
        sa.Column("thread_id", sa.BigInteger(), nullable=False),
        sa.Column("repo_name", sa.String(80), nullable=False),
        sa.Column("description", sa.Text(), nullable=False, server_default=""),
        sa.Column("reason", sa.Text(), nullable=False),
        sa.Column("approved_commit", sa.String(64), nullable=False),
        sa.Column("remote_id", sa.BigInteger(), nullable=True),
        sa.Column("remote_url", sa.String(300), nullable=True),
        sa.Column("state", sa.String(16), nullable=False, server_default="proposed"),
        sa.Column("card_message_id", sa.BigInteger(), nullable=True),
        sa.Column("decided_by_user_id", sa.BigInteger(), nullable=True),
        sa.Column("decided_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("finished_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("output", sa.Text(), nullable=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.CheckConstraint(
            "state IN ('proposed', 'approved', 'running', 'succeeded', 'failed', 'cancelled', 'unknown')",
            name=op.f("ck_github_repo_requests_github_repo_request_state"),
        ),
    )
    op.create_index(
        op.f("ix_github_repo_requests_recent"),
        "github_repo_requests",
        ["project_id", "created_at"],
    )

    op.create_table(
        "project_remotes",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True),
        sa.Column("project_id", sa.String(100), nullable=False, unique=True),
        sa.Column("provider", sa.String(30), nullable=False, server_default="github"),
        sa.Column("repo_owner", sa.String(100), nullable=False),
        sa.Column("repo_name", sa.String(100), nullable=False),
        sa.Column("remote_id", sa.BigInteger(), nullable=True),
        sa.Column("url", sa.String(300), nullable=False),
        sa.Column("enabled", sa.Boolean(), nullable=False, server_default="true"),
        sa.Column("last_pushed_commit", sa.String(64), nullable=True),
        sa.Column("last_pushed_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("last_ci_run_id", sa.BigInteger(), nullable=True),
        sa.Column("last_ci_status", sa.String(40), nullable=True),
        sa.Column("last_ci_conclusion", sa.String(40), nullable=True),
        sa.Column("last_ci_summary", sa.Text(), nullable=True),
        sa.Column(
            "last_ci_artifacts",
            postgresql.JSONB(none_as_null=True),
            nullable=False,
            server_default=sa.text("'[]'::jsonb"),
        ),
        sa.Column("last_error", sa.Text(), nullable=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
    )


def downgrade() -> None:
    op.drop_table("project_remotes")
    op.drop_index(op.f("ix_github_repo_requests_recent"), table_name="github_repo_requests")
    op.drop_table("github_repo_requests")
