"""Weekly subscription usage samples for the /stats command.

Revision ID: a2c4e6f8b1d3
Revises: f1a3b5c7d9e2
"""

import sqlalchemy as sa
from alembic import op

revision = "a2c4e6f8b1d3"  # pragma: allowlist secret
down_revision = "f1a3b5c7d9e2"  # pragma: allowlist secret
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "subscription_limit_samples",
        sa.Column("id", sa.BigInteger(), primary_key=True, autoincrement=True),
        sa.Column("profile_id", sa.String(100), nullable=False),
        sa.Column("observed_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("weekly_used_percent", sa.Float(), nullable=False),
        sa.Column("weekly_reset_at", sa.DateTime(timezone=True), nullable=True),
    )
    op.create_index(
        "ix_subscription_limit_samples_profile_observed",
        "subscription_limit_samples",
        ["profile_id", "observed_at"],
    )


def downgrade() -> None:
    op.drop_index(
        "ix_subscription_limit_samples_profile_observed",
        table_name="subscription_limit_samples",
    )
    op.drop_table("subscription_limit_samples")
