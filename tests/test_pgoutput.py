from datetime import datetime, timezone

import pytest

from pgtide import pgoutput as po
from pgtide.lsn import format_lsn, parse_lsn

import wire


def test_lsn_roundtrip():
    assert parse_lsn("16/B374D848") == (0x16 << 32) | 0xB374D848
    assert format_lsn(parse_lsn("0/1")) == "0/1"
    assert format_lsn(parse_lsn("FFFFFFFF/FFFFFFFF")) == "FFFFFFFF/FFFFFFFF"
    with pytest.raises(ValueError):
        parse_lsn("12345")


def test_begin_and_commit():
    b = po.decode(wire.begin(100, 0, 42))
    assert b == po.Begin(100, datetime(2000, 1, 1, tzinfo=timezone.utc), 42)
    c = po.decode(wire.commit(100, 120, 1_000_000))
    assert (c.commit_lsn, c.end_lsn) == (100, 120)
    assert c.commit_ts == datetime(2000, 1, 1, 0, 0, 1, tzinfo=timezone.utc)


def test_relation():
    r = po.decode(wire.relation(7, "public", "orders", [("id", 23, -1, True), ("note", 25, -1, False)]))
    assert r.qualified_name == "public.orders"
    assert r.key_indexes == (0,)
    assert r.columns[1] == po.Column("note", 25, -1, False)


def test_empty_namespace_means_pg_catalog():
    r = po.decode(wire.relation(7, "", "t", [("a", 23, -1, False)]))
    assert r.namespace == "pg_catalog"


def test_insert_with_null_and_unicode():
    m = po.decode(wire.insert(7, ["1", None, "ऑर्डर ✓"]))
    assert m == po.Insert(7, ("1", None, "ऑर्डर ✓"))


def test_update_forms():
    plain = po.decode(wire.update(7, ["1", "<unchanged>"]))
    assert plain.old is None and plain.new == ("1", po.UNCHANGED_TOAST)
    keyed = po.decode(wire.update(7, ["2", "x"], old=["1", None], old_kind="K"))
    assert keyed.old_kind == "K" and keyed.old == ("1", None)
    full = po.decode(wire.update(7, ["1", "y"], old=["1", "x"], old_kind="O"))
    assert full.old_kind == "O"


def test_delete_and_truncate():
    assert po.decode(wire.delete(7, ["1", None])) == po.Delete(7, ("1", None), "K")
    t = po.decode(wire.truncate([7, 8], options=3))
    assert t == po.Truncate((7, 8), cascade=True, restart_identity=True)


def test_logical_message():
    m = po.decode(wire.message("pgtide.sync", b"abc", lsn=55))
    assert m == po.LogicalMessage(False, 55, "pgtide.sync", b"abc")


@pytest.mark.parametrize(
    "payload",
    [b"", b"Z", wire.insert(7, ["1"])[:-1], wire.insert(7, ["1"]) + b"x", b"I" + b"\x00\x00\x00\x07" + b"X"],
)
def test_malformed_messages_are_rejected(payload):
    with pytest.raises(po.ProtocolError):
        po.decode(payload)
