"""Usage records keep the prompt tokens a call wrote to the provider's cache.

Revision ID: b5d7f9a1c3e6
Revises: a4c6e8f0b2d5
"""

import sqlalchemy as sa
from alembic import op

revision = "b5d7f9a1c3e6"  # pragma: allowlist secret - migration identifier
down_revision = "a4c6e8f0b2d5"  # pragma: allowlist secret - migration identifier
branch_labels = None
depends_on = None

_TABLE = "usage_records"
_COLUMN = "cache_creation_input_tokens"


def upgrade() -> None:
    # Older calls stay NULL: what they wrote to the cache was never recorded.
    op.add_column(_TABLE, sa.Column(_COLUMN, sa.BigInteger(), nullable=True))


def downgrade() -> None:
    op.drop_column(_TABLE, _COLUMN)
