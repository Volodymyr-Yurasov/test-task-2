import uuid
from datetime import datetime
from typing import Any

from shopflow_common.idempotency import idempotency_tables
from shopflow_common.messaging.inbox import inbox_tables
from shopflow_common.outbox import outbox_tables
from sqlalchemy import (
    BigInteger,
    CheckConstraint,
    DateTime,
    Float,
    ForeignKey,
    Index,
    Integer,
    Text,
    func,
    text,
)
from sqlalchemy.dialects.postgresql import ENUM, JSONB, UUID
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column

ORDER_STATUSES = ("PENDING", "CONFIRMED", "CANCELLED")
SAGA_STATUSES = ("RUNNING", "COMPENSATING", "COMPLETED", "CANCELLED")
STEP_OUTCOMES = ("succeeded", "retry", "failed", "skipped", "event")


class Base(DeclarativeBase):
    pass


outbox = outbox_tables(Base.metadata)
idempotency = idempotency_tables(Base.metadata)
inbox = inbox_tables(Base.metadata)


class OrderRow(Base):
    __tablename__ = "orders"
    __table_args__ = (
        CheckConstraint("total_cents > 0", name="ck_orders_total_positive"),
        Index("ix_orders_user_created", "user_id", "created_at"),
    )
    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True)
    user_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True))
    status: Mapped[str] = mapped_column(
        ENUM(*ORDER_STATUSES, name="order_status", create_type=False)
    )
    cancel_reason: Mapped[str | None] = mapped_column(Text)
    total_cents: Mapped[int] = mapped_column(Integer)
    customer_lat: Mapped[float] = mapped_column(Float)
    customer_lon: Mapped[float] = mapped_column(Float)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())


class OrderLineRow(Base):
    __tablename__ = "order_lines"
    __table_args__ = (
        CheckConstraint("qty > 0", name="ck_order_lines_qty_positive"),
        CheckConstraint("unit_price_cents >= 0", name="ck_order_lines_price_non_negative"),
    )
    order_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey("orders.id"), primary_key=True
    )
    product_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True)
    qty: Mapped[int] = mapped_column(Integer)
    unit_price_cents: Mapped[int] = mapped_column(Integer)


class SagaRow(Base):
    __tablename__ = "sagas"
    __table_args__ = (
        Index(
            "ix_sagas_due",
            "next_run_at",
            postgresql_where=text("status IN ('RUNNING', 'COMPENSATING')"),
        ),
    )
    order_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey("orders.id"), primary_key=True
    )
    state: Mapped[dict[str, Any]] = mapped_column(JSONB)
    status: Mapped[str] = mapped_column(ENUM(*SAGA_STATUSES, name="saga_status", create_type=False))
    step: Mapped[str] = mapped_column(Text)
    next_run_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    lease_until: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    lease_owner: Mapped[str | None] = mapped_column(Text)
    traceparent: Mapped[str | None] = mapped_column(Text)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())


class SagaStepRow(Base):
    __tablename__ = "saga_steps"
    __table_args__ = (Index("ix_saga_steps_order", "order_id", "id"),)
    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    order_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), ForeignKey("sagas.order_id"))
    step: Mapped[str] = mapped_column(Text)
    outcome: Mapped[str] = mapped_column(
        ENUM(*STEP_OUTCOMES, name="saga_step_outcome", create_type=False)
    )
    detail: Mapped[dict[str, Any]] = mapped_column(JSONB, server_default=text("'{}'::jsonb"))
    started_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    finished_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))


class ProcessedCallbackRow(Base):
    __tablename__ = "processed_callbacks"
    callback_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True)
    received_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )
