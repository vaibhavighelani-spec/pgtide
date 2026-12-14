"""Mapping from Postgres types to Arrow types, and parsers for text values.

pgoutput (protocol v1) sends every value in Postgres' text output format. The
replication session pins ``DateStyle=ISO`` and ``TimeZone=UTC`` (see
``stream.SESSION_OPTIONS``) so the formats below are stable.

Types not listed here are kept as their text form. That never loses data, and
narrowing them to real Arrow types is on the roadmap.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, time, timezone
from decimal import Decimal
from typing import Any, Callable, Optional

import pyarrow as pa

BOOL = 16
BYTEA = 17
NAME = 19
INT8 = 20
INT2 = 21
INT4 = 23
TEXT = 25
OID = 26
JSON = 114
FLOAT4 = 700
FLOAT8 = 701
BPCHAR = 1042
VARCHAR = 1043
DATE = 1082
TIME = 1083
TIMESTAMP = 1114
TIMESTAMPTZ = 1184
NUMERIC = 1700
UUID = 2950
JSONB = 3802

MAX_DECIMAL128_PRECISION = 38


class UnsupportedValue(ValueError):
    """A value has no faithful representation in the column's Arrow type."""


@dataclass(frozen=True)
class ColumnType:
    arrow: pa.DataType
    parse: Callable[[str], Any]


def numeric_precision_scale(type_mod: int) -> Optional[tuple]:
    """Precision and scale of ``numeric(p, s)``, or None if unconstrained."""
    if type_mod < 4:
        return None
    mod = type_mod - 4
    precision = (mod >> 16) & 0xFFFF
    scale = mod & 0x7FF
    if mod & 0x400:  # Postgres 15+ allows negative scales, stored in 11 bits
        scale -= 0x800
    return precision, scale


def _parse_bool(s: str) -> bool:
    # The output function writes t/f; a ::text cast writes true/false.
    if s in ("t", "true"):
        return True
    if s in ("f", "false"):
        return False
    raise UnsupportedValue(f"not a boolean: {s!r}")


def _parse_decimal(s: str) -> Decimal:
    if s in ("NaN", "Infinity", "-Infinity"):
        raise UnsupportedValue(f"numeric {s} cannot be stored as an Arrow decimal")
    return Decimal(s)


def _parse_date(s: str) -> date:
    if s in ("infinity", "-infinity") or s.endswith(" BC"):
        raise UnsupportedValue(f"date {s!r} is outside Arrow's range")
    return date.fromisoformat(s)


def _parse_timestamp(s: str) -> datetime:
    if s in ("infinity", "-infinity") or s.endswith(" BC"):
        raise UnsupportedValue(f"timestamp {s!r} is outside Arrow's range")
    return datetime.fromisoformat(s)


def _parse_timestamptz(s: str) -> datetime:
    return _parse_timestamp(s).astimezone(timezone.utc)


def _parse_bytea(s: str) -> bytes:
    if not s.startswith("\\x"):
        raise UnsupportedValue("bytea must use bytea_output=hex")
    return bytes.fromhex(s[2:])


_STRING = ColumnType(pa.string(), str)

_SIMPLE = {
    BOOL: ColumnType(pa.bool_(), _parse_bool),
    INT2: ColumnType(pa.int16(), int),
    INT4: ColumnType(pa.int32(), int),
    INT8: ColumnType(pa.int64(), int),
    OID: ColumnType(pa.uint32(), int),
    FLOAT4: ColumnType(pa.float32(), float),
    FLOAT8: ColumnType(pa.float64(), float),
    TEXT: _STRING,
    VARCHAR: _STRING,
    BPCHAR: _STRING,
    NAME: _STRING,
    UUID: _STRING,
    JSON: _STRING,
    JSONB: _STRING,
    DATE: ColumnType(pa.date32(), _parse_date),
    TIME: ColumnType(pa.time64("us"), time.fromisoformat),
    TIMESTAMP: ColumnType(pa.timestamp("us"), _parse_timestamp),
    TIMESTAMPTZ: ColumnType(pa.timestamp("us", tz="UTC"), _parse_timestamptz),
    BYTEA: ColumnType(pa.binary(), _parse_bytea),
}


def column_type(type_oid: int, type_mod: int = -1) -> ColumnType:
    """The Arrow type and text parser for a Postgres column."""
    if type_oid == NUMERIC:
        ps = numeric_precision_scale(type_mod)
        if ps is not None:
            precision, scale = ps
            if 0 < precision <= MAX_DECIMAL128_PRECISION and 0 <= scale <= precision:
                return ColumnType(pa.decimal128(precision, scale), _parse_decimal)
        return _STRING  # unconstrained numeric: keep the exact text
    return _SIMPLE.get(type_oid, _STRING)
