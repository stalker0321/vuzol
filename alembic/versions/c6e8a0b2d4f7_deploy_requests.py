"""Deploys the owner approved in Telegram; the host runner claims a row before it deploys.

Revision ID: c6e8a0b2d4f7
Revises: b5d7f9a1c3e6
"""

import sqlalchemy as sa
from alembic import op

revision = "c6e8a0b2d4f7"  # pragma: allowlist secret - migration identifier
down_revision = "b5d7f9a1c3e6"  # pragma: allowlist secret - migration identifier
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "deploy_requests",
        sa.Column("id", sa.UUID(), primary_key=True),
        sa.Column("commit_sha", sa.String(40), nullable=False),
        sa.Column("requested_by_user_id", sa.BigInteger(), nullable=False),
        sa.Column("chat_id", sa.BigInteger(), nullable=False),
        sa.Column("thread_id", sa.BigInteger(), nullable=False),
        sa.Column("state", sa.String(10), nullable=False),
        sa.Column(
            "created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()
        ),
        sa.Column("finished_at", sa.DateTime(timezone=True)),
        sa.CheckConstraint(
            "state IN ('approved', 'running', 'succeeded', 'failed', 'cancelled')",
            name=op.f("ck_deploy_requests_deploy_request_state"),
        ),
        sa.CheckConstraint(
            "commit_sha ~ '^[0-9a-f]{40}$'",
            name=op.f("ck_deploy_requests_deploy_request_commit_sha"),
        ),
    )


def downgrade() -> None:
    op.drop_table("deploy_requests")
