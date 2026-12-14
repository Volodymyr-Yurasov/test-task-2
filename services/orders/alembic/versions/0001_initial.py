"""orders initial schema

Revision ID: 0001
Revises:
"""

import sqlalchemy as sa
from alembic import op
from shopflow_common.migrations.v1 import create_idempotency_v1, create_inbox_v1, create_outbox_v1
from sqlalchemy.dialects import postgresql as pg

revision = "0001"
down_revision = None
branch_labels = None
depends_on = None

ORDER_STATUSES = ("PENDING", "CONFIRMED", "CANCELLED")
SAGA_STATUSES = ("RUNNING", "COMPENSATING", "COMPLETED", "CANCELLED")
STEP_OUTCOMES = ("succeeded", "retry", "failed", "skipped", "event")


def _ts(name: str, *, default: bool = True, nullable: bool = False) -> sa.Column:
    return sa.Column(
        name,
        sa.DateTime(timezone=True),
        nullable=nullable,
        server_default=sa.func.now() if default else None,
    )


def upgrade() -> None:
    bind = op.get_bind()
    pg.ENUM(*ORDER_STATUSES, name="order_status", create_type=False).create(bind, checkfirst=False)
    pg.ENUM(*SAGA_STATUSES, name="saga_status", create_type=False).create(bind, checkfirst=False)
    pg.ENUM(*STEP_OUTCOMES, name="saga_step_outcome", create_type=False).create(
        bind, checkfirst=False
    )

    op.create_table(
        "orders",
        sa.Column("id", pg.UUID(as_uuid=True), primary_key=True),
        sa.Column("user_id", pg.UUID(as_uuid=True), nullable=False),
        sa.Column(
            "status",
            pg.ENUM(*ORDER_STATUSES, name="order_status", create_type=False),
            nullable=False,
        ),
        sa.Column("cancel_reason", sa.Text),
        sa.Column("total_cents", sa.Integer, nullable=False),
        sa.Column("customer_lat", sa.Float, nullable=False),
        sa.Column("customer_lon", sa.Float, nullable=False),
        _ts("created_at"),
        _ts("updated_at"),
        sa.CheckConstraint("total_cents > 0", name="ck_orders_total_positive"),
    )
    op.create_index("ix_orders_user_created", "orders", ["user_id", "created_at"])
    op.create_table(
        "order_lines",
        sa.Column("order_id", pg.UUID(as_uuid=True), sa.ForeignKey("orders.id"), primary_key=True),
        sa.Column("product_id", pg.UUID(as_uuid=True), primary_key=True),
        sa.Column("qty", sa.Integer, nullable=False),
        sa.Column("unit_price_cents", sa.Integer, nullable=False),
        sa.CheckConstraint("qty > 0", name="ck_order_lines_qty_positive"),
        sa.CheckConstraint("unit_price_cents >= 0", name="ck_order_lines_price_non_negative"),
    )
    op.create_table(
        "sagas",
        sa.Column("order_id", pg.UUID(as_uuid=True), sa.ForeignKey("orders.id"), primary_key=True),
        sa.Column("state", pg.JSONB, nullable=False),
        sa.Column(
            "status",
            pg.ENUM(*SAGA_STATUSES, name="saga_status", create_type=False),
            nullable=False,
        ),
        sa.Column("step", sa.Text, nullable=False),
        _ts("next_run_at", default=False, nullable=True),
        _ts("lease_until", default=False, nullable=True),
        sa.Column("lease_owner", sa.Text),
        sa.Column("traceparent", sa.Text),
        _ts("created_at"),
        _ts("updated_at"),
    )
    op.create_index(
        "ix_sagas_due",
        "sagas",
        ["next_run_at"],
        postgresql_where=sa.text("status IN ('RUNNING', 'COMPENSATING')"),
    )
    op.create_table(
        "saga_steps",
        sa.Column("id", sa.BigInteger, sa.Identity(always=False), primary_key=True),
        sa.Column(
            "order_id", pg.UUID(as_uuid=True), sa.ForeignKey("sagas.order_id"), nullable=False
        ),
        sa.Column("step", sa.Text, nullable=False),
        sa.Column(
            "outcome",
            pg.ENUM(*STEP_OUTCOMES, name="saga_step_outcome", create_type=False),
            nullable=False,
        ),
        sa.Column("detail", pg.JSONB, nullable=False, server_default=sa.text("'{}'::jsonb")),
        _ts("started_at", default=False),
        _ts("finished_at", default=False),
    )
    op.create_index("ix_saga_steps_order", "saga_steps", ["order_id", "id"])
    op.create_index(
        "ix_saga_steps_skipped",
        "saga_steps",
        ["order_id"],
        postgresql_where=sa.text("outcome = 'skipped'"),
    )
    op.create_table(
        "processed_callbacks",
        sa.Column("callback_id", pg.UUID(as_uuid=True), primary_key=True),
        _ts("received_at"),
    )

    # Shared tables from the FROZEN v1 helpers (never from the live library models).
    create_outbox_v1(op)
    create_inbox_v1(op)
    create_idempotency_v1(op)


def downgrade() -> None:
    for table in (
        "idempotency_keys",
        "consumer_position",
        "inbox",
        "outbox_aggregate_seq",
        "outbox",
        "processed_callbacks",
        "saga_steps",
        "sagas",
        "order_lines",
        "orders",
    ):
        op.drop_table(table)
    for enum in ("idempotency_status", "saga_step_outcome", "saga_status", "order_status"):
        pg.ENUM(name=enum).drop(op.get_bind())
