from datetime import date, datetime, time, timezone
from decimal import Decimal

import pyarrow as pa
import pytest

from pgtide import pgoutput as po
from pgtide import types as t
from pgtide.txn import AssemblyError, TransactionAssembler

import wire


def numeric_mod(p, s):
    return ((p << 16) | (s & 0x7FF)) + 4


def test_numeric_typmod():
    assert t.numeric_precision_scale(numeric_mod(12, 2)) == (12, 2)
    assert t.numeric_precision_scale(-1) is None
    assert t.column_type(t.NUMERIC, numeric_mod(12, 2)).arrow == pa.decimal128(12, 2)
    assert t.column_type(t.NUMERIC, -1).arrow == pa.string()
    assert t.column_type(t.NUMERIC, numeric_mod(60, 2)).arrow == pa.string()


@pytest.mark.parametrize(
    "oid,text,expected",
    [
        (t.BOOL, "t", True),
        (t.INT8, "-9223372036854775808", -(2**63)),
        (t.FLOAT8, "Infinity", float("inf")),
        (t.DATE, "2024-02-29", date(2024, 2, 29)),
        (t.TIME, "13:14:15.000001", time(13, 14, 15, 1)),
        (t.TIMESTAMP, "2024-01-02 03:04:05.5", datetime(2024, 1, 2, 3, 4, 5, 500000)),
        (t.TIMESTAMPTZ, "2024-01-02 03:04:05+00", datetime(2024, 1, 2, 3, 4, 5, tzinfo=timezone.utc)),
        (t.BYTEA, "\\xdeadbeef", b"\xde\xad\xbe\xef"),
        (t.JSONB, '{"a": 1}', '{"a": 1}'),
        (t.NUMERIC, "12.50", Decimal("12.50")),
    ],
)
def test_parsers(oid, text, expected):
    mod = numeric_mod(10, 2) if oid == t.NUMERIC else -1
    assert t.column_type(oid, mod).parse(text) == expected


@pytest.mark.parametrize("oid,text", [(t.DATE, "infinity"), (t.TIMESTAMP, "0044-03-15 00:00:00 BC")])
def test_out_of_range_values_are_rejected(oid, text):
    with pytest.raises(t.UnsupportedValue):
        t.column_type(oid).parse(text)


COLS = [("id", 23, -1, True), ("name", 25, -1, False)]


def assemble(*payloads):
    a = TransactionAssembler()
    out = [a.feed(po.decode(p)) for p in payloads]
    return [x for x in out if x is not None]


def test_assembles_transaction():
    [txn] = assemble(
        wire.relation(1, "public", "t", COLS),
        wire.begin(90, 0, 5),
        wire.insert(1, ["1", "a"]),
        wire.update(1, ["1", "b"]),
        wire.delete(1, ["1", None]),
        wire.commit(90, 100, 0),
    )
    assert (txn.xid, txn.end_lsn) == (5, 100)
    assert [(c.op, c.seq) for c in txn.changes] == [("I", 0), ("U", 1), ("D", 2)]


def test_key_change_becomes_delete_then_insert():
    [txn] = assemble(
        wire.relation(1, "public", "t", COLS),
        wire.begin(90, 0, 5),
        wire.update(1, ["2", "a"], old=["1", None], old_kind="K"),
        wire.commit(90, 100, 0),
    )
    assert [(c.op, c.values[0]) for c in txn.changes] == [("D", "1"), ("I", "2")]


def test_full_identity_update_with_same_key_stays_update():
    [txn] = assemble(
        wire.relation(1, "public", "t", COLS, identity="f"),
        wire.begin(90, 0, 5),
        wire.update(1, ["1", "new"], old=["1", "old"], old_kind="O"),
        wire.commit(90, 100, 0),
    )
    assert [c.op for c in txn.changes] == ["U"]


def test_schema_change_mid_transaction_is_tracked_per_change():
    [txn] = assemble(
        wire.relation(1, "public", "t", COLS),
        wire.begin(90, 0, 5),
        wire.insert(1, ["1", "a"]),
        wire.relation(1, "public", "t", COLS + [("extra", 23, -1, False)]),
        wire.insert(1, ["2", "b", "7"]),
        wire.commit(90, 100, 0),
    )
    assert len(txn.changes[0].relation.columns) == 2
    assert len(txn.changes[1].relation.columns) == 3


@pytest.mark.parametrize(
    "payloads",
    [
        [wire.insert(1, ["1", "a"])],  # change outside a transaction
        [wire.begin(1, 0, 1), wire.insert(1, ["1", "a"])],  # unknown relation
        [wire.begin(1, 0, 1), wire.begin(2, 0, 2)],  # nested begin
    ],
)
def test_out_of_order_streams_are_rejected(payloads):
    with pytest.raises(AssemblyError):
        assemble(*payloads)
