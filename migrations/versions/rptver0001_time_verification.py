"""time report facts carry verification state and reasons (ADR-049, IMP-AGT-03)

Revision ID: rptver0001
Revises: rpteff0001
Create Date: 2026-12-17
"""

from __future__ import annotations

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "rptver0001"
down_revision: str | None = "rpteff0001"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.add_column(
        "report_time_facts",
        sa.Column(
            "verification_state",
            sa.String(length=16),
            server_default="UNVERIFIED",
            nullable=False,
        ),
    )
    op.add_column(
        "report_time_facts",
        sa.Column(
            "verification_reasons",
            postgresql.JSONB(astext_type=sa.Text()),
            server_default=sa.text("'[]'::jsonb"),
            nullable=False,
        ),
    )
    op.execute(
        "UPDATE report_time_facts SET verification_reasons = '[\"LEGACY\"]'::jsonb "
        "WHERE verification_state = 'UNVERIFIED'"
    )


def downgrade() -> None:
    op.drop_column("report_time_facts", "verification_reasons")
    op.drop_column("report_time_facts", "verification_state")
