"""Rebuild a table's current state from its change log and compare it with Postgres.

This is the project's correctness oracle: after any run (including runs that
were killed part-way), replaying the lake's change log must give exactly the
rows that are in the source table.
"""

from __future__ import annotations

import math
from dataclasses import dataclass, field

import psycopg2
import psycopg2.extensions
import pyarrow as pa
from psycopg2 import sql

from .lake import META_COLUMNS, Lake
from .stream import SESSION_OPTIONS
from .types import column_type


def materialize(lake: Lake, table: str) -> tuple[list[str], dict]:
    """Replay the change log. Returns (key column names, {key: row dict})."""
    columns = lake.latest_columns(table)
    key_cols = [c["name"] for c in columns if c["is_key"]]
    if not key_cols:
        raise ValueError(f"{table} has no replica identity key; cannot materialize")

    state: dict = {}
    last_deleted = None  # (lsn, seq, row) of the most recent delete
    for row in lake.read_changelog(table).to_pylist():
        op = row["_op"]
        if op == "T":
            state.clear()
            continue
        key = tuple(row.get(k) for k in key_cols)
        if op == "D":
            last_deleted = (row["_lsn"], row["_seq"], state.pop(key, None))
            continue

        unchanged = row["_unchanged_toast"] or []
        values = {k: v for k, v in row.items() if k not in META_COLUMNS}
        if unchanged:
            if op == "U":
                previous = state.get(key)
            else:
                # An insert produced by a primary-key change. Its unchanged
                # TOAST values live in the row deleted just before it.
                previous = None
                if last_deleted and last_deleted[0] == row["_lsn"] and last_deleted[1] == row["_seq"] - 1:
                    previous = last_deleted[2]
            if previous is None:
                raise ValueError(f"{table}: unchanged TOAST value for unknown row {key}")
            for name in unchanged:
                values[name] = previous.get(name)
        state[key] = values
    return key_cols, state


@dataclass
class VerifyReport:
    table: str
    source_rows: int
    lake_rows: int
    missing: list = field(default_factory=list)  # keys in Postgres, not in the lake
    unexpected: list = field(default_factory=list)  # keys in the lake, not in Postgres
    mismatched: list = field(default_factory=list)  # (key, column, source, lake)

    @property
    def ok(self) -> bool:
        return not (self.missing or self.unexpected or self.mismatched)

    def summary(self) -> str:
        status = "OK" if self.ok else "MISMATCH"
        return (
            f"{status} {self.table}: source={self.source_rows} lake={self.lake_rows} "
            f"missing={len(self.missing)} unexpected={len(self.unexpected)} "
            f"mismatched={len(self.mismatched)}"
        )


def read_source(dsn: str, table: str, columns: list) -> dict:
    """Read the source table's rows, parsed by the same rules as the lake."""
    schema, name = table.split(".", 1)
    types = [column_type(c["type_oid"], c["type_mod"]) for c in columns]
    query = sql.SQL("SELECT {} FROM {}").format(
        sql.SQL(", ").join(sql.Identifier(c["name"]) for c in columns),
        sql.Identifier(schema, name),
    )
    key_idx = [i for i, c in enumerate(columns) if c["is_key"]]
    rows = {}
    with psycopg2.connect(dsn, options=SESSION_OPTIONS) as conn, conn.cursor() as cur:
        # Receive every column exactly as the type's output function writes
        # it, the same text pgoutput sends. (A ::text cast is not the same:
        # it trims char(n) padding and spells booleans differently.)
        as_text = psycopg2.extensions.new_type(
            tuple({c["type_oid"] for c in columns}), "PGTIDE_TEXT", lambda value, _cur: value
        )
        psycopg2.extensions.register_type(as_text, cur)
        cur.execute(query)
        for raw in cur:
            values = [None if v is None else t.parse(v) for v, t in zip(raw, types)]
            # Round-trip through the Arrow type so both sides have the same
            # precision (a real column stored as float32, for instance).
            values = [pa.array([v], type=t.arrow).to_pylist()[0] for v, t in zip(values, types)]
            row = {c["name"]: v for c, v in zip(columns, values)}
            rows[tuple(values[i] for i in key_idx)] = row
    return rows


def _same(a, b) -> bool:
    if isinstance(a, float) and isinstance(b, float) and math.isnan(a) and math.isnan(b):
        return True  # Postgres treats NaN as equal to itself; so do we
    return a == b


def verify_table(dsn: str, lake: Lake, table: str) -> VerifyReport:
    columns = lake.latest_columns(table)
    _, lake_rows = materialize(lake, table)
    source_rows = read_source(dsn, table, columns)
    report = VerifyReport(table, len(source_rows), len(lake_rows))
    for key in source_rows.keys() - lake_rows.keys():
        report.missing.append(key)
    for key in lake_rows.keys() - source_rows.keys():
        report.unexpected.append(key)
    for key in source_rows.keys() & lake_rows.keys():
        src, got = source_rows[key], lake_rows[key]
        for c in columns:
            if not _same(src[c["name"]], got.get(c["name"])):
                report.mismatched.append((key, c["name"], src[c["name"]], got.get(c["name"])))
    return report
