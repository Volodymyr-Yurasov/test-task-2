"""payments initial schema

Revision ID: 0001
Revises:
"""

import sqlalchemy as sa
from alembic import op
from shopflow_common.migrations.v1 import create_idempotency_v1, create_outbox_v1
from sqlalchemy.dialects import postgresql as pg

revision = "0001"
down_revision = None
branch_labels = None
depends_on = None

STATUSES = ("pending", "authorized", "failed", "void_requested", "voided", "captured", "refunded")
OPS = ("authorize", "capture", "void", "refund")
OP_STATES = ("pending", "done", "failed")


def _uuid_pk() -> sa.Column:
    return sa.Column(
        "id", pg.UUID(as_uuid=True), primary_key=True, server_default=sa.text("gen_random_uuid()")
    )


def upgrade() -> None:
    bind = op.get_bind()
    pg.ENUM(*STATUSES, name="payment_status", create_type=False).create(bind, checkfirst=False)
    pg.ENUM(*OPS, name="payment_op_kind", create_type=False).create(bind, checkfirst=False)
    pg.ENUM(*OP_STATES, name="payment_op_state", create_type=False).create(bind, checkfirst=False)

    op.create_table(
        "payments",
        _uuid_pk(),
        sa.Column("order_id", pg.UUID(as_uuid=True), nullable=False, unique=True),
        sa.Column("amount_cents", sa.Integer, nullable=False),
        sa.Column("captured_cents", sa.Integer, nullable=False, server_default="0"),
        sa.Column("refunded_cents", sa.Integer, nullable=False, server_default="0"),
        sa.Column(
            "status",
            pg.ENUM(*STATUSES, name="payment_status", create_type=False),
            nullable=False,
        ),
        sa.Column(
            "created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()
        ),
        sa.Column(
            "updated_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()
        ),
        # A tombstone (void-by-order before any authorize) has amount 0; real payments > 0.
        sa.CheckConstraint(
            "amount_cents > 0 OR (amount_cents = 0 AND status = 'voided')",
            name="ck_payments_amount",
        ),
        sa.CheckConstraint(
            "captured_cents >= 0 AND refunded_cents >= 0", name="ck_payments_non_negative"
        ),
        sa.CheckConstraint("captured_cents <= amount_cents", name="ck_payments_captured_le_amount"),
        sa.CheckConstraint(
            "refunded_cents <= captured_cents", name="ck_payments_refunded_le_captured"
        ),
    )
    op.create_table(
        "payment_ops",
        _uuid_pk(),
        sa.Column(
            "payment_id", pg.UUID(as_uuid=True), sa.ForeignKey("payments.id"), nullable=False
        ),
        sa.Column("op", pg.ENUM(*OPS, name="payment_op_kind", create_type=False), nullable=False),
        sa.Column("amount_cents", sa.Integer, nullable=False),
        sa.Column(
            "state", pg.ENUM(*OP_STATES, name="payment_op_state", create_type=False), nullable=False
        ),
        sa.Column(
            "created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()
        ),
        sa.Column("processed_at", sa.DateTime(timezone=True)),
    )
    op.create_index(
        "ix_payment_ops_pending",
        "payment_ops",
        ["created_at"],
        postgresql_where=sa.text("state = 'pending'"),
    )
    op.create_table(
        "chaos_config",
        sa.Column("id", sa.SmallInteger, primary_key=True, server_default="1"),
        sa.Column("latency_p50_ms", sa.Float, nullable=False),
        sa.Column("latency_p99_ms", sa.Float, nullable=False),
        sa.Column("error_rate", sa.Float, nullable=False),
        sa.Column("timeout_rate", sa.Float, nullable=False),
        sa.Column("duplicate_callback_rate", sa.Float, nullable=False),
        sa.Column("fail_authorize", sa.Boolean, nullable=False),
        sa.CheckConstraint("id = 1", name="ck_chaos_single_row"),
    )

    # Shared tables from the FROZEN v1 helpers (never from the live library models).
    create_outbox_v1(op)
    create_idempotency_v1(op)


def downgrade() -> None:
    for table in (
        "idempotency_keys",
        "outbox_aggregate_seq",
        "outbox",
        "chaos_config",
        "payment_ops",
        "payments",
    ):
        op.drop_table(table)
    for enum in ("idempotency_status", "payment_op_state", "payment_op_kind", "payment_status"):
        pg.ENUM(name=enum).drop(op.get_bind())
