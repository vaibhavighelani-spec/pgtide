"""Decoder for Postgres' built-in ``pgoutput`` logical replication protocol.

Each replication message carries one protocol message. This module turns the
raw bytes into small immutable dataclasses. It implements protocol version 1
(text-format column values), which every Postgres version from 10 onwards
supports.

Reference: "Logical Replication Message Formats" in the Postgres docs.
"""

from __future__ import annotations

import struct
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Optional, Union

PG_EPOCH = datetime(2000, 1, 1, tzinfo=timezone.utc)


class _Unchanged:
    """Marker for a TOASTed column value the server did not resend."""

    _instance = None

    def __new__(cls):
        if cls._instance is None:
            cls._instance = super().__new__(cls)
        return cls._instance

    def __repr__(self) -> str:
        return "UNCHANGED_TOAST"


UNCHANGED_TOAST = _Unchanged()

# A column value as it comes off the wire: NULL, "not resent", text or binary.
Value = Union[None, _Unchanged, str, bytes]
TupleData = tuple  # tuple[Value, ...]


class ProtocolError(ValueError):
    """The bytes are not a valid pgoutput message."""


def pg_timestamp(micros: int) -> datetime:
    """Convert microseconds since 2000-01-01 UTC (Postgres' epoch)."""
    return PG_EPOCH + timedelta(microseconds=micros)


# --------------------------------------------------------------------------
# Message types
# --------------------------------------------------------------------------


@dataclass(frozen=True)
class Column:
    name: str
    type_oid: int
    type_mod: int
    is_key: bool


@dataclass(frozen=True)
class Relation:
    relid: int
    namespace: str
    name: str
    replica_identity: str  # 'd' default, 'n' nothing, 'f' full, 'i' index
    columns: tuple  # tuple[Column, ...]

    @property
    def qualified_name(self) -> str:
        return f"{self.namespace}.{self.name}"

    @property
    def key_indexes(self) -> tuple:
        return tuple(i for i, c in enumerate(self.columns) if c.is_key)


@dataclass(frozen=True)
class Begin:
    final_lsn: int
    commit_ts: datetime
    xid: int


@dataclass(frozen=True)
class Commit:
    flags: int
    commit_lsn: int
    end_lsn: int
    commit_ts: datetime


@dataclass(frozen=True)
class Origin:
    lsn: int
    name: str


@dataclass(frozen=True)
class TypeInfo:
    oid: int
    namespace: str
    name: str


@dataclass(frozen=True)
class Insert:
    relid: int
    new: TupleData


@dataclass(frozen=True)
class Update:
    relid: int
    new: TupleData
    old: Optional[TupleData] = None
    old_kind: Optional[str] = None  # 'K' key columns only, 'O' full old row


@dataclass(frozen=True)
class Delete:
    relid: int
    old: TupleData
    old_kind: str  # 'K' or 'O'


@dataclass(frozen=True)
class Truncate:
    relids: tuple
    cascade: bool
    restart_identity: bool


@dataclass(frozen=True)
class LogicalMessage:
    transactional: bool
    lsn: int
    prefix: str
    content: bytes


Message = Union[
    Begin, Commit, Origin, Relation, TypeInfo, Insert, Update, Delete, Truncate, LogicalMessage
]


# --------------------------------------------------------------------------
# Byte reader
# --------------------------------------------------------------------------


class _Reader:
    __slots__ = ("buf", "pos")

    def __init__(self, buf: bytes):
        self.buf = memoryview(buf)
        self.pos = 0

    def _take(self, n: int) -> memoryview:
        end = self.pos + n
        if end > len(self.buf):
            raise ProtocolError(f"message truncated: wanted {n} bytes at offset {self.pos}")
        chunk = self.buf[self.pos:end]
        self.pos = end
        return chunk

    def _unpack(self, fmt: str):
        size = struct.calcsize(fmt)
        return struct.unpack(fmt, self._take(size))[0]

    def u8(self) -> int:
        return self._unpack("!B")

    def i16(self) -> int:
        return self._unpack("!h")

    def i32(self) -> int:
        return self._unpack("!i")

    def u32(self) -> int:
        return self._unpack("!I")

    def i64(self) -> int:
        return self._unpack("!q")

    def u64(self) -> int:
        return self._unpack("!Q")

    def char(self) -> str:
        return chr(self.u8())

    def cstring(self) -> str:
        end = bytes(self.buf[self.pos:]).find(b"\x00")
        if end < 0:
            raise ProtocolError("unterminated string")
        text = bytes(self._take(end)).decode("utf-8")
        self.pos += 1  # skip the terminator
        return text

    def raw(self, n: int) -> bytes:
        return bytes(self._take(n))

    def done(self) -> bool:
        return self.pos == len(self.buf)


def _tuple(r: _Reader) -> TupleData:
    ncols = r.i16()
    values = []
    for _ in range(ncols):
        kind = r.char()
        if kind == "n":
            values.append(None)
        elif kind == "u":
            values.append(UNCHANGED_TOAST)
        elif kind == "t":
            values.append(r.raw(r.i32()).decode("utf-8"))
        elif kind == "b":
            values.append(r.raw(r.i32()))
        else:
            raise ProtocolError(f"unknown tuple value kind {kind!r}")
    return tuple(values)


# --------------------------------------------------------------------------
# Decoders, one per message tag
# --------------------------------------------------------------------------


def _begin(r: _Reader) -> Begin:
    return Begin(final_lsn=r.u64(), commit_ts=pg_timestamp(r.i64()), xid=r.u32())


def _commit(r: _Reader) -> Commit:
    return Commit(flags=r.u8(), commit_lsn=r.u64(), end_lsn=r.u64(), commit_ts=pg_timestamp(r.i64()))


def _origin(r: _Reader) -> Origin:
    return Origin(lsn=r.u64(), name=r.cstring())


def _relation(r: _Reader) -> Relation:
    relid = r.u32()
    namespace = r.cstring() or "pg_catalog"  # empty string means pg_catalog
    name = r.cstring()
    replica_identity = r.char()
    columns = []
    for _ in range(r.i16()):
        flags = r.u8()
        columns.append(
            Column(name=r.cstring(), type_oid=r.u32(), type_mod=r.i32(), is_key=bool(flags & 1))
        )
    return Relation(relid, namespace, name, replica_identity, tuple(columns))


def _type(r: _Reader) -> TypeInfo:
    return TypeInfo(oid=r.u32(), namespace=r.cstring(), name=r.cstring())


def _expect(r: _Reader, wanted: str) -> None:
    got = r.char()
    if got != wanted:
        raise ProtocolError(f"expected {wanted!r} marker, got {got!r}")


def _insert(r: _Reader) -> Insert:
    relid = r.u32()
    _expect(r, "N")
    return Insert(relid, _tuple(r))


def _update(r: _Reader) -> Update:
    relid = r.u32()
    marker = r.char()
    old = old_kind = None
    if marker in ("K", "O"):
        old_kind = marker
        old = _tuple(r)
        marker = r.char()
    if marker != "N":
        raise ProtocolError(f"expected 'N' marker in update, got {marker!r}")
    return Update(relid, _tuple(r), old, old_kind)


def _delete(r: _Reader) -> Delete:
    relid = r.u32()
    kind = r.char()
    if kind not in ("K", "O"):
        raise ProtocolError(f"expected 'K' or 'O' marker in delete, got {kind!r}")
    return Delete(relid, _tuple(r), kind)


def _truncate(r: _Reader) -> Truncate:
    nrels = r.i32()
    options = r.u8()
    relids = tuple(r.u32() for _ in range(nrels))
    return Truncate(relids, cascade=bool(options & 1), restart_identity=bool(options & 2))


def _message(r: _Reader) -> LogicalMessage:
    flags = r.u8()
    lsn = r.u64()
    prefix = r.cstring()
    content = r.raw(r.i32())
    return LogicalMessage(bool(flags & 1), lsn, prefix, content)


_DECODERS = {
    "B": _begin,
    "C": _commit,
    "O": _origin,
    "R": _relation,
    "Y": _type,
    "I": _insert,
    "U": _update,
    "D": _delete,
    "T": _truncate,
    "M": _message,
}


def decode(payload: bytes) -> Message:
    """Decode one pgoutput protocol message."""
    if not payload:
        raise ProtocolError("empty message")
    r = _Reader(payload)
    tag = r.char()
    decoder = _DECODERS.get(tag)
    if decoder is None:
        raise ProtocolError(f"unsupported message tag {tag!r}")
    msg = decoder(r)
    if not r.done():
        raise ProtocolError(f"{len(r.buf) - r.pos} trailing bytes after {tag!r} message")
    return msg
