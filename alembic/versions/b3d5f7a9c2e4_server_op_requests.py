"""Server operations proposed by the system project's lead and decided by the owner.

Revision ID: b3d5f7a9c2e4
Revises: a2c4e6f8b1d3
"""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision = "b3d5f7a9c2e4"  # pragma: allowlist secret - migration identifier
down_revision = "a2c4e6f8b1d3"  # pragma: allowlist secret - migration identifier
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "server_op_requests",
        sa.Column("id", sa.UUID(), primary_key=True),
        sa.Column("project_id", sa.String(100), nullable=False),
        sa.Column("goal_id", sa.UUID(), nullable=False),
        sa.Column("owner_user_id", sa.BigInteger(), nullable=False),
        sa.Column("chat_id", sa.BigInteger(), nullable=False),
        sa.Column("thread_id", sa.BigInteger(), nullable=False),
        sa.Column("op_id", sa.String(50), nullable=False),
        sa.Column("params", postgresql.JSONB(), nullable=False),
        sa.Column("title", sa.String(200), nullable=False),
        sa.Column("reason", sa.Text(), nullable=False),
        sa.Column("state", sa.String(10), nullable=False),
        sa.Column("card_message_id", sa.BigInteger()),
        sa.Column("decided_by_user_id", sa.BigInteger()),
        sa.Column("decided_at", sa.DateTime(timezone=True)),
        sa.Column("finished_at", sa.DateTime(timezone=True)),
        sa.Column("output", sa.Text()),
        sa.Column(
            "created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()
        ),
        sa.CheckConstraint(
            "state IN ('proposed', 'approved', 'running', 'succeeded', 'failed', 'cancelled')",
            name=op.f("ck_server_op_requests_server_op_request_state"),
        ),
    )
    op.create_index(
        "ix_server_op_requests_recent", "server_op_requests", ["project_id", "created_at"]
    )


def downgrade() -> None:
    op.drop_table("server_op_requests")
