"""Helpers for Postgres log sequence numbers (LSNs).

Postgres prints an LSN as two hex numbers, ``XXXXXXXX/YYYYYYYY``: the high and
low 32 bits of a 64-bit WAL position. Internally pgtide always uses the integer
form so LSNs compare and sort correctly.
"""

from __future__ import annotations


def parse_lsn(text: str) -> int:
    """Turn ``'16/B374D848'`` into an integer."""
    hi, sep, lo = text.strip().partition("/")
    if not sep:
        raise ValueError(f"not an LSN: {text!r}")
    return (int(hi, 16) << 32) | int(lo, 16)


def format_lsn(value: int) -> str:
    """Turn an integer LSN back into Postgres' ``'16/B374D848'`` form."""
    if value < 0 or value >= 1 << 64:
        raise ValueError(f"LSN out of range: {value}")
    return f"{value >> 32:X}/{value & 0xFFFFFFFF:X}"
