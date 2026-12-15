"""payment_ops.traceparent: the trace of the request that queued the op

The processor applies the op later, outside any request; it resumes this trace context so
the callback it emits (and everything orders does with it) stays in the saga's one trace.

Revision ID: 0002
Revises: 0001
"""

import sqlalchemy as sa
from alembic import op

revision = "0002"
down_revision = "0001"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column("payment_ops", sa.Column("traceparent", sa.Text, nullable=True))


def downgrade() -> None:
    op.drop_column("payment_ops", "traceparent")
