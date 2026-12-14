"""Outbox table definitions, bound to a caller-supplied MetaData.

Every service includes these tables in its own metadata (and therefore in its own
Alembic migrations). There is deliberately no global shared declarative Base.
"""

from dataclasses import dataclass
from datetime import datetime
from typing import Any
from uuid import UUID

from sqlalchemy import (
    BigInteger,
    Boolean,
    Column,
    DateTime,
    Index,
    Integer,
    MetaData,
    Table,
    Text,
    func,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.dialects.postgresql import UUID as PG_UUID

OUTBOX_TABLE = "outbox"
AGGREGATE_SEQ_TABLE = "outbox_aggregate_seq"


@dataclass(frozen=True)
class OutboxTables:
    outbox: Table
    aggregate_seq: Table


@dataclass(frozen=True)
class OutboxRow:
    """A row handed to a Sink."""

    id: int
    message_id: UUID
    aggregate_id: UUID
    aggregate_seq: int
    routing_key: str
    body: dict[str, Any]
    headers: dict[str, str]
    sink: str
    created_at: datetime


def outbox_tables(metadata: MetaData) -> OutboxTables:
    """Register (or return the already registered) outbox tables on `metadata`."""
    if OUTBOX_TABLE in metadata.tables:
        return OutboxTables(metadata.tables[OUTBOX_TABLE], metadata.tables[AGGREGATE_SEQ_TABLE])
    outbox = Table(
        OUTBOX_TABLE,
        metadata,
        Column("id", BigInteger, primary_key=True, autoincrement=True),
        Column("message_id", PG_UUID(as_uuid=True), nullable=False, unique=True),
        Column("aggregate_id", PG_UUID(as_uuid=True), nullable=False),
        Column("aggregate_seq", Integer, nullable=False),
        Column("routing_key", Text, nullable=False),
        Column("body", JSONB, nullable=False),
        Column("headers", JSONB, nullable=False, server_default=text("'{}'::jsonb")),
        Column("sink", Text, nullable=False, server_default="amqp"),
        Column("failed", Boolean, nullable=False, server_default=text("false")),
        Column("created_at", DateTime(timezone=True), nullable=False, server_default=func.now()),
        Column("published_at", DateTime(timezone=True), nullable=True),
        Index(
            "ix_outbox_unpublished",
            "id",
            postgresql_where=text("published_at IS NULL"),
        ),
    )
    seq = Table(
        AGGREGATE_SEQ_TABLE,
        metadata,
        Column("aggregate_id", PG_UUID(as_uuid=True), primary_key=True),
        # One gap-free counter per (aggregate, sink): webhook rows never leave holes in
        # the AMQP stream that consumers order by.
        Column("sink", Text, primary_key=True, server_default="amqp"),
        Column("last_seq", Integer, nullable=False),
    )
    return OutboxTables(outbox, seq)
