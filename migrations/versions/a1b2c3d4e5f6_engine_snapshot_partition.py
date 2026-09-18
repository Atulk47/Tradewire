"""engine_snapshots: record the Kafka partition (Phase 6 recovery)

Revision ID: a1b2c3d4e5f6
Revises: 6e1f98294b36
Create Date: 2026-09-18 02:40:00.000000
"""
from __future__ import annotations

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = 'a1b2c3d4e5f6'
down_revision: str | None = '6e1f98294b36'
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    # New column is nullable-free with a default of 0 for any existing rows, then
    # the default is dropped so the application always supplies it.
    op.add_column(
        "engine_snapshots",
        sa.Column("kafka_partition", sa.Integer(), nullable=False, server_default="0"),
    )
    op.alter_column("engine_snapshots", "kafka_partition", server_default=None)


def downgrade() -> None:
    op.drop_column("engine_snapshots", "kafka_partition")
