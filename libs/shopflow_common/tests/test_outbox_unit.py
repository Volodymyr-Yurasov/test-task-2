import pytest
from shopflow_common.outbox import outbox_tables
from shopflow_common.outbox.relay import MAX_BACKOFF, backoff_delay, lock_key
from sqlalchemy import MetaData

pytestmark = pytest.mark.unit


def test_lock_key_is_stable_signed_64bit_and_per_service() -> None:
    assert lock_key("orders") == lock_key("orders")
    assert lock_key("orders") != lock_key("payments")
    assert -(2**63) <= lock_key("orders") < 2**63
    assert lock_key("orders") == lock_key("orders")  # no per-process hash randomisation


def test_backoff_is_exponential_and_capped() -> None:
    delays = [backoff_delay(n) for n in range(0, 10)]
    assert delays[0] == 0.0
    assert delays[1] < delays[2] < delays[3]
    assert max(delays) == MAX_BACKOFF


def test_outbox_tables_bind_to_caller_metadata_once() -> None:
    md = MetaData()
    t1 = outbox_tables(md)
    assert outbox_tables(md) == t1
    assert set(md.tables) == {"outbox", "outbox_aggregate_seq"}
    cols = set(t1.outbox.c.keys())
    assert {"message_id", "sink", "failed", "published_at", "headers"} <= cols


def test_seq_counter_keyed_by_aggregate_and_sink() -> None:
    seq = outbox_tables(MetaData()).aggregate_seq
    assert [c.name for c in seq.primary_key.columns] == ["aggregate_id", "sink"]
