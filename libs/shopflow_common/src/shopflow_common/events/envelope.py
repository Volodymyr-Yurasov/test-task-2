"""Event envelope shared by every ShopFlow event."""

import os
import time
import uuid
from datetime import UTC, datetime

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field


def uuid7() -> uuid.UUID:
    """RFC 9562 UUIDv7 (time-ordered). Python 3.12 has no uuid.uuid7."""
    ms = time.time_ns() // 1_000_000
    rand = int.from_bytes(os.urandom(10), "big")
    value = (ms & ((1 << 48) - 1)) << 80
    value |= 0x7 << 76
    value |= ((rand >> 62) & 0xFFF) << 64
    value |= 0b10 << 62
    value |= rand & ((1 << 62) - 1)
    return uuid.UUID(int=value)


def _utcnow() -> datetime:
    return datetime.now(UTC)


class EventEnvelope[P: BaseModel](BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    message_id: uuid.UUID = Field(default_factory=uuid7)
    type: str
    version: int
    aggregate_id: uuid.UUID
    aggregate_seq: int
    occurred_at: AwareDatetime = Field(default_factory=_utcnow)
    producer: str
    payload: P
