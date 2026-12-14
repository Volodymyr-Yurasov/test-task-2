"""FROZEN v1 DDL for the shared tables (outbox, inbox, idempotency keys).

These helpers must NEVER be edited after release: service migrations call them, so editing
one would silently change what an old revision builds on a fresh database. A schema change
means a new `vN` module with new helpers plus a new migration in each service.

Each helper takes the Alembic `op` object and uses explicit `op.create_table` / indexes (and
explicit enum creation). A drift test compares the result with the library's table
definitions so the models cannot move away from this DDL unnoticed.
"""

from typing import Any

import sqlalchemy as sa
from sqlalchemy.dialects import postgresql as pg


def create_outbox_v1(op: Any) -> None:
    op.create_table(
        "outbox",
        sa.Column("id", sa.BigInteger, primary_key=True, autoincrement=True),
        sa.Column("message_id", pg.UUID(as_uuid=True), nullable=False),
        sa.Column("aggregate_id", pg.UUID(as_uuid=True), nullable=False),
        sa.Column("aggregate_seq", sa.Integer, nullable=False),
        sa.Column("routing_key", sa.Text, nullable=False),
        sa.Column("body", pg.JSONB, nullable=False),
        sa.Column("headers", pg.JSONB, nullable=False, server_default=sa.text("'{}'::jsonb")),
        sa.Column("sink", sa.Text, nullable=False, server_default="amqp"),
        sa.Column("failed", sa.Boolean, nullable=False, server_default=sa.text("false")),
        sa.Column(
            "created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()
        ),
        sa.Column("published_at", sa.DateTime(timezone=True), nullable=True),
        sa.UniqueConstraint("message_id"),
    )
    op.create_index(
        "ix_outbox_unpublished",
        "outbox",
        ["id"],
        postgresql_where=sa.text("published_at IS NULL"),
    )
    op.create_table(
        "outbox_aggregate_seq",
        sa.Column("aggregate_id", pg.UUID(as_uuid=True), nullable=False),
        sa.Column("sink", sa.Text, nullable=False, server_default="amqp"),
        sa.Column("last_seq", sa.Integer, nullable=False),
        sa.PrimaryKeyConstraint("aggregate_id", "sink"),
    )


def create_inbox_v1(op: Any) -> None:
    op.create_table(
        "inbox",
        sa.Column("message_id", pg.UUID(as_uuid=True), primary_key=True),
        sa.Column("producer", sa.Text, nullable=False),
        sa.Column("aggregate_id", pg.UUID(as_uuid=True), nullable=False),
        sa.Column("aggregate_seq", sa.Integer, nullable=False),
        sa.Column("status", sa.Text, nullable=False),
        sa.Column("body", pg.JSONB, nullable=False),
        sa.Column("headers", pg.JSONB, nullable=False, server_default=sa.text("'{}'::jsonb")),
        sa.Column(
            "received_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()
        ),
        sa.CheckConstraint("status IN ('processed', 'parked')", name="ck_inbox_status"),
    )
    op.create_index(
        "ix_inbox_parked",
        "inbox",
        ["producer", "aggregate_id", "aggregate_seq"],
        postgresql_where=sa.text("status = 'parked'"),
    )
    op.create_index("ix_inbox_received_at", "inbox", ["received_at"])
    op.create_table(
        "consumer_position",
        sa.Column("producer", sa.Text, nullable=False),
        sa.Column("aggregate_id", pg.UUID(as_uuid=True), nullable=False),
        sa.Column("last_seq", sa.Integer, nullable=False),
        sa.PrimaryKeyConstraint("producer", "aggregate_id"),
    )


def create_idempotency_v1(op: Any) -> None:
    status = pg.ENUM("in_progress", "completed", name="idempotency_status", create_type=False)
    status.create(op.get_bind(), checkfirst=False)
    op.create_table(
        "idempotency_keys",
        sa.Column("principal", sa.Text, nullable=False),
        sa.Column("key", sa.Text, nullable=False),
        sa.Column("request_hash", sa.CHAR(64), nullable=False),
        sa.Column("status", status, nullable=False, server_default="in_progress"),
        sa.Column("response_status", sa.Integer, nullable=True),
        sa.Column("response_body", pg.JSONB, nullable=True),
        sa.Column(
            "created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()
        ),
        sa.PrimaryKeyConstraint("principal", "key"),
    )
