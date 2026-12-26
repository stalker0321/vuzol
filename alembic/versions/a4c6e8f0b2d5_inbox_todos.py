"""Todos are inbox records with a state, a due date and an important flag.

Revision ID: a4c6e8f0b2d5
Revises: e9a1c3d5f7b2
"""

import sqlalchemy as sa
from alembic import op

revision = "a4c6e8f0b2d5"  # pragma: allowlist secret - migration identifier
down_revision = "e9a1c3d5f7b2"  # pragma: allowlist secret - migration identifier
branch_labels = None
depends_on = None

_TABLE = "inbox_items"
_CHECK = "ck_inbox_items_todo_state"


def upgrade() -> None:
    op.add_column(_TABLE, sa.Column("todo_state", sa.String(10)))
    op.add_column(_TABLE, sa.Column("due_at", sa.DateTime(timezone=True)))
    op.add_column(_TABLE, sa.Column("done_at", sa.DateTime(timezone=True)))
    op.add_column(
        _TABLE,
        sa.Column("todo_important", sa.Boolean(), nullable=False, server_default=sa.text("false")),
    )
    op.create_check_constraint(op.f(_CHECK), _TABLE, "todo_state IN ('open', 'done', 'dropped')")
    # Until now a todo was a note with one of these tags. Birthday rules («ДР <имя>») carry
    # the tag too, but there is nothing in them to check off.
    op.execute(
        "UPDATE inbox_items SET todo_state = 'open' "
        "WHERE removed_at IS NULL "
        "AND lower(tags::text)::jsonb ?| ARRAY['todo', 'туду'] "
        "AND title NOT LIKE '%ДР%'"
    )


def downgrade() -> None:
    op.drop_constraint(op.f(_CHECK), _TABLE, type_="check")
    for column in ("todo_important", "done_at", "due_at", "todo_state"):
        op.drop_column(_TABLE, column)
