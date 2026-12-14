"""Builders for pgoutput messages, used by the unit tests to produce real wire bytes."""

import struct


def cstr(s: str) -> bytes:
    return s.encode() + b"\x00"


def tuple_data(values) -> bytes:
    out = struct.pack("!h", len(values))
    for v in values:
        if v is None:
            out += b"n"
        elif v == "<unchanged>":
            out += b"u"
        else:
            data = v.encode()
            out += b"t" + struct.pack("!i", len(data)) + data
    return out


def begin(final_lsn: int, ts_micros: int, xid: int) -> bytes:
    return b"B" + struct.pack("!QqI", final_lsn, ts_micros, xid)


def commit(commit_lsn: int, end_lsn: int, ts_micros: int) -> bytes:
    return b"C" + struct.pack("!BQQq", 0, commit_lsn, end_lsn, ts_micros)


def relation(relid, namespace, name, columns, identity="d") -> bytes:
    """columns: list of (name, type_oid, type_mod, is_key)."""
    out = b"R" + struct.pack("!I", relid) + cstr(namespace) + cstr(name) + identity.encode()
    out += struct.pack("!h", len(columns))
    for col, oid, mod, key in columns:
        out += struct.pack("!B", 1 if key else 0) + cstr(col) + struct.pack("!Ii", oid, mod)
    return out


def insert(relid, values) -> bytes:
    return b"I" + struct.pack("!I", relid) + b"N" + tuple_data(values)


def update(relid, new, old=None, old_kind="K") -> bytes:
    out = b"U" + struct.pack("!I", relid)
    if old is not None:
        out += old_kind.encode() + tuple_data(old)
    return out + b"N" + tuple_data(new)


def delete(relid, old, kind="K") -> bytes:
    return b"D" + struct.pack("!I", relid) + kind.encode() + tuple_data(old)


def truncate(relids, options=0) -> bytes:
    return b"T" + struct.pack("!iB", len(relids), options) + b"".join(struct.pack("!I", r) for r in relids)


def message(prefix: str, content: bytes, lsn=0, transactional=False) -> bytes:
    return (
        b"M" + struct.pack("!BQ", 1 if transactional else 0, lsn) + cstr(prefix)
        + struct.pack("!i", len(content)) + content
    )
