"""notifications initial schema

Revision ID: 0001
Revises:
"""

import sqlalchemy as sa
from alembic import op
from shopflow_common.migrations.v1 import create_inbox_v1
from sqlalchemy.dialects import postgresql as pg

revision = "0001"
down_revision = None
branch_labels = None
depends_on = None

TEMPLATES = ("order_confirmed", "order_cancelled", "payment_refunded")


def upgrade() -> None:
    pg.ENUM(*TEMPLATES, name="notification_template", create_type=False).create(
        op.get_bind(), checkfirst=False
    )
    op.create_table(
        "notifications",
        sa.Column("id", pg.UUID(as_uuid=True), primary_key=True),
        sa.Column("message_id", pg.UUID(as_uuid=True), nullable=False, unique=True),
        sa.Column("user_id", pg.UUID(as_uuid=True), nullable=False),
        sa.Column("order_id", pg.UUID(as_uuid=True), nullable=False),
        sa.Column(
            "template",
            pg.ENUM(*TEMPLATES, name="notification_template", create_type=False),
            nullable=False,
        ),
        sa.Column("rendered", sa.Text, nullable=False),
        sa.Column(
            "sent_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()
        ),
    )
    op.create_index("ix_notifications_user", "notifications", ["user_id", "sent_at"])
    op.create_table(
        "order_owners",
        sa.Column("order_id", pg.UUID(as_uuid=True), primary_key=True),
        sa.Column("user_id", pg.UUID(as_uuid=True), nullable=False),
        sa.Column(
            "created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()
        ),
    )
    create_inbox_v1(op)


def downgrade() -> None:
    for table in ("consumer_position", "inbox", "order_owners", "notifications"):
        op.drop_table(table)
    pg.ENUM(name="notification_template").drop(op.get_bind())
