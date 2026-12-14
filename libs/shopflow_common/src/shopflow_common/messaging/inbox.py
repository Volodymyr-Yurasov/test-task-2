"""Inbox and consumer position tables, bound to a caller-supplied MetaData, and the
pure per-aggregate ordering decision.

`inbox` deduplicates deliveries by message_id and holds events that arrived ahead of
their predecessors (`parked`). `consumer_position` holds the last applied sequence per
(producer, aggregate_id): different producers keep independent counters for the same
aggregate id (e.g. an order id).
"""

from dataclasses import dataclass

from sqlalchemy import (
    CheckConstraint,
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

INBOX_TABLE = "inbox"
POSITION_TABLE = "consumer_position"


@dataclass(frozen=True)
class InboxTables:
    inbox: Table
    consumer_position: Table


def inbox_tables(metadata: MetaData) -> InboxTables:
    """Register (or return the already registered) inbox tables on `metadata`."""
    if INBOX_TABLE in metadata.tables:
        return InboxTables(metadata.tables[INBOX_TABLE], metadata.tables[POSITION_TABLE])
    inbox = Table(
        INBOX_TABLE,
        metadata,
        Column("message_id", PG_UUID(as_uuid=True), primary_key=True),
        Column("producer", Text, nullable=False),
        Column("aggregate_id", PG_UUID(as_uuid=True), nullable=False),
        Column("aggregate_seq", Integer, nullable=False),
        Column("status", Text, nullable=False),
        Column("body", JSONB, nullable=False),
        Column("headers", JSONB, nullable=False, server_default=text("'{}'::jsonb")),
        Column("received_at", DateTime(timezone=True), nullable=False, server_default=func.now()),
        CheckConstraint("status IN ('processed', 'parked')", name="ck_inbox_status"),
        Index(
            "ix_inbox_parked",
            "producer",
            "aggregate_id",
            "aggregate_seq",
            postgresql_where=text("status = 'parked'"),
        ),
        Index("ix_inbox_received_at", "received_at"),  # retention (prune) and gap sweeps
    )
    position = Table(
        POSITION_TABLE,
        metadata,
        Column("producer", Text, primary_key=True),
        Column("aggregate_id", PG_UUID(as_uuid=True), primary_key=True),
        Column("last_seq", Integer, nullable=False),
    )
    return InboxTables(inbox, position)


@dataclass(frozen=True)
class Duplicate:
    """seq <= last applied: stale or already applied; record and ack."""


@dataclass(frozen=True)
class Process:
    """seq == last + 1: apply now, then drain parked successors."""


@dataclass(frozen=True)
class Park:
    """seq > last + 1: a predecessor is missing; park until it arrives."""


OrderDecision = Duplicate | Process | Park


def decide_order(last_seq: int, seq: int) -> OrderDecision:
    if seq <= last_seq:
        return Duplicate()
    if seq == last_seq + 1:
        return Process()
    return Park()
