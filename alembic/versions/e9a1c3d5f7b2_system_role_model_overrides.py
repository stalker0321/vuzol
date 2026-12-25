"""Owner-chosen models of the installation-wide personal roles.

Revision ID: e9a1c3d5f7b2
Revises: d7f9b1c3e5a8
"""

import sqlalchemy as sa
from alembic import op

revision = "e9a1c3d5f7b2"  # pragma: allowlist secret - migration identifier
down_revision = "d7f9b1c3e5a8"  # pragma: allowlist secret - migration identifier
branch_labels = None
depends_on = None

_TABLE = "system_role_model_overrides"


def upgrade() -> None:
    op.create_table(
        _TABLE,
        sa.Column("role_key", sa.String(40), nullable=False),
        sa.Column("profile_id", sa.String(100), nullable=False),
        sa.Column("model", sa.String(200), nullable=False),
        sa.Column("content_revision", sa.String(64), nullable=False),
        sa.Column("updated_by", sa.BigInteger()),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.PrimaryKeyConstraint("role_key", name=op.f("pk_system_role_model_overrides")),
    )


def downgrade() -> None:
    op.drop_table(_TABLE)
