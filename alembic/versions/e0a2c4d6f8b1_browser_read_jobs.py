"""Lead jobs that read public web pages, with the screenshots they kept.

Revision ID: e0a2c4d6f8b1
Revises: d8f0b2c4e6a9
"""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision = "e0a2c4d6f8b1"  # pragma: allowlist secret - migration identifier
down_revision = "d8f0b2c4e6a9"  # pragma: allowlist secret - migration identifier
branch_labels = None
depends_on = None

_TABLE = "lead_jobs"
_KIND = "ck_lead_jobs_lead_job_kind"
_SCREENSHOTS = "ck_lead_jobs_lead_job_screenshots"


def upgrade() -> None:
    op.drop_constraint(op.f(_KIND), _TABLE, type_="check")
    op.create_check_constraint(op.f(_KIND), _TABLE, "kind IN ('research', 'browser_read')")
    op.add_column(_TABLE, sa.Column("screenshots", postgresql.JSONB(none_as_null=True)))
    op.create_check_constraint(
        op.f(_SCREENSHOTS),
        _TABLE,
        "CASE WHEN screenshots IS NULL THEN true "
        "WHEN kind <> 'browser_read' OR jsonb_typeof(screenshots) <> 'array' THEN false "
        "ELSE jsonb_array_length(screenshots) <= 3 END",
    )


def downgrade() -> None:
    op.drop_constraint(op.f(_SCREENSHOTS), _TABLE, type_="check")
    op.drop_column(_TABLE, "screenshots")
    # The older schema cannot hold these jobs, and nothing refers to them by key.
    op.execute("DELETE FROM lead_jobs WHERE kind = 'browser_read'")
    op.drop_constraint(op.f(_KIND), _TABLE, type_="check")
    op.create_check_constraint(op.f(_KIND), _TABLE, "kind = 'research'")
