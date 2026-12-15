import uuid
from datetime import datetime

from shopflow_common.idempotency import idempotency_tables
from shopflow_common.outbox import outbox_tables
from sqlalchemy import (
    Boolean,
    CheckConstraint,
    DateTime,
    Float,
    ForeignKey,
    Index,
    Integer,
    SmallInteger,
    Text,
    func,
    text,
)
from sqlalchemy.dialects.postgresql import ENUM, UUID
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column

from payments.domain.payment import STATUSES

OPS = ("authorize", "capture", "void", "refund")
OP_STATES = ("pending", "done", "failed")


class Base(DeclarativeBase):
    pass


outbox = outbox_tables(Base.metadata)
idempotency = idempotency_tables(Base.metadata)


class PaymentRow(Base):
    __tablename__ = "payments"
    __table_args__ = (
        # A tombstone (void-by-order before any authorize) has amount 0; real payments > 0.
        CheckConstraint(
            "amount_cents > 0 OR (amount_cents = 0 AND status = 'voided')",
            name="ck_payments_amount",
        ),
        CheckConstraint(
            "captured_cents >= 0 AND refunded_cents >= 0", name="ck_payments_non_negative"
        ),
        CheckConstraint("captured_cents <= amount_cents", name="ck_payments_captured_le_amount"),
        CheckConstraint(
            "refunded_cents <= captured_cents", name="ck_payments_refunded_le_captured"
        ),
    )
    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        primary_key=True,
        default=uuid.uuid4,
        server_default=text("gen_random_uuid()"),
    )
    order_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), unique=True)
    amount_cents: Mapped[int] = mapped_column(Integer)
    captured_cents: Mapped[int] = mapped_column(Integer, server_default="0")
    refunded_cents: Mapped[int] = mapped_column(Integer, server_default="0")
    status: Mapped[str] = mapped_column(ENUM(*STATUSES, name="payment_status", create_type=False))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())


class PaymentOp(Base):
    __tablename__ = "payment_ops"
    __table_args__ = (
        Index(
            "ix_payment_ops_pending",
            "created_at",
            postgresql_where=text("state = 'pending'"),
        ),
    )
    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        primary_key=True,
        default=uuid.uuid4,
        server_default=text("gen_random_uuid()"),
    )
    payment_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("payments.id"))
    op: Mapped[str] = mapped_column(ENUM(*OPS, name="payment_op_kind", create_type=False))
    amount_cents: Mapped[int] = mapped_column(Integer)
    state: Mapped[str] = mapped_column(ENUM(*OP_STATES, name="payment_op_state", create_type=False))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    processed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    # W3C traceparent of the request that queued the op; the processor resumes it.
    traceparent: Mapped[str | None] = mapped_column(Text)


class ChaosConfigRow(Base):
    """Single row (id = 1) shared by api and worker."""

    __tablename__ = "chaos_config"
    __table_args__ = (CheckConstraint("id = 1", name="ck_chaos_single_row"),)
    id: Mapped[int] = mapped_column(SmallInteger, primary_key=True, server_default="1")
    latency_p50_ms: Mapped[float] = mapped_column(Float)
    latency_p99_ms: Mapped[float] = mapped_column(Float)
    error_rate: Mapped[float] = mapped_column(Float)
    timeout_rate: Mapped[float] = mapped_column(Float)
    duplicate_callback_rate: Mapped[float] = mapped_column(Float)
    fail_authorize: Mapped[bool] = mapped_column(Boolean)
