"""Count only approved idle time in the time-report projection.

Revision ID: rpteff0001
Revises: rptrls0001

`report_time_facts` kept only tracked duration, so the time report counted every second a
timer ran. ADR-025 defines effective time as `duration - idle where review_state !=
APPROVED`; the worklog now sends that figure with each entry event. Historical facts carry
no idle detail, so they keep their tracked duration until the entry is next projected.
"""

from __future__ import annotations

from alembic import op

revision = "rpteff0001"
down_revision = "rptrls0001"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute(
        "ALTER TABLE report_time_facts "
        "ADD COLUMN effective_seconds INTEGER NOT NULL DEFAULT 0"
    )
    op.execute("UPDATE report_time_facts SET effective_seconds = duration_seconds")


def downgrade() -> None:
    op.execute("ALTER TABLE report_time_facts DROP COLUMN effective_seconds")
