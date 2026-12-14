"""Idempotency table definition, bound to a caller-supplied MetaData."""

from dataclasses import dataclass

from sqlalchemy import CHAR, Column, DateTime, Enum, Integer, MetaData, Table, Text, func
from sqlalchemy.dialects.postgresql import JSONB

IDEMPOTENCY_TABLE = "idempotency_keys"
MAX_KEY_LENGTH = 255


@dataclass(frozen=True)
class IdempotencyTables:
    keys: Table


def idempotency_tables(metadata: MetaData) -> IdempotencyTables:
    """Register (or return the already registered) idempotency table on `metadata`."""
    if IDEMPOTENCY_TABLE in metadata.tables:
        return IdempotencyTables(metadata.tables[IDEMPOTENCY_TABLE])
    keys = Table(
        IDEMPOTENCY_TABLE,
        metadata,
        Column("principal", Text, primary_key=True),
        Column("key", Text, primary_key=True),
        Column("request_hash", CHAR(64), nullable=False),
        Column(
            "status",
            Enum("in_progress", "completed", name="idempotency_status"),
            nullable=False,
            server_default="in_progress",
        ),
        Column("response_status", Integer, nullable=True),
        Column("response_body", JSONB, nullable=True),
        Column("created_at", DateTime(timezone=True), nullable=False, server_default=func.now()),
    )
    return IdempotencyTables(keys)
