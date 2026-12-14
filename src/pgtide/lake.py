"""The lake: Parquet change-log files plus an atomic commit log.

Layout::

    <root>/
      <schema>.<table>/data/<first-lsn>-<last-lsn>-<id>.parquet
      _pgtide/log/00000000000000000001.json
      _pgtide/log/00000000000000000002.json
      ...

A batch of transactions is committed in two steps:

1. Write one Parquet file per (table, schema version) and fsync it.
2. Create the next numbered log entry listing those files. The entry is first
   written to a temp file and fsynced, then hard-linked into place. ``link``
   refuses to overwrite, so two writers can never both claim the same number.

Readers only trust files named by a log entry. A crash between steps 1 and 2
leaves orphaned files that nobody reads and the next run deletes. The highest
``last_end_lsn`` in the log is the replication checkpoint; transactions at or
below it are skipped when Postgres resends them, which is what makes delivery
exactly-once.
"""

from __future__ import annotations

import json
import os
import uuid
from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Iterable, Optional

import pyarrow as pa
import pyarrow.parquet as pq

from . import pgoutput as po
from .lsn import format_lsn
from .txn import Transaction
from .types import column_type

LOG_DIR = Path("_pgtide") / "log"
LOG_NAME_WIDTH = 20

META_FIELDS = [
    pa.field("_op", pa.string(), nullable=False),
    pa.field("_lsn", pa.uint64(), nullable=False),
    pa.field("_seq", pa.int32(), nullable=False),
    pa.field("_xid", pa.int64(), nullable=False),
    pa.field("_commit_ts", pa.timestamp("us", tz="UTC"), nullable=False),
    pa.field("_unchanged_toast", pa.list_(pa.string())),
]
META_COLUMNS = [f.name for f in META_FIELDS]

PARQUET_META_COLUMNS = b"pgtide.columns"
PARQUET_META_TABLE = b"pgtide.table"


class ConcurrentCommitError(RuntimeError):
    """Another writer committed the same log entry number first."""


def crash_point(name: str) -> None:
    """Fault injection for tests: die here if PGTIDE_CRASH_POINT names this spot."""
    if os.environ.get("PGTIDE_CRASH_POINT") == name:
        os._exit(17)


def _fsync_dir(path: Path) -> None:
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _columns_json(relation: po.Relation) -> list:
    return [
        {"name": c.name, "type_oid": c.type_oid, "type_mod": c.type_mod, "is_key": c.is_key}
        for c in relation.columns
    ]


@dataclass(frozen=True)
class DataFile:
    table: str
    path: str  # relative to the lake root
    rows: int
    min_lsn: int
    max_lsn: int
    columns: list


class Lake:
    def __init__(self, root: os.PathLike | str):
        self.root = Path(root)
        self.log_dir = self.root / LOG_DIR

    # -- reading the log ---------------------------------------------------

    def _entry_numbers(self) -> list[int]:
        if not self.log_dir.exists():
            return []
        numbers = []
        for p in self.log_dir.iterdir():
            if p.suffix == ".json" and p.stem.isdigit():
                numbers.append(int(p.stem))
        return sorted(numbers)

    def _entry_path(self, number: int) -> Path:
        return self.log_dir / f"{number:0{LOG_NAME_WIDTH}d}.json"

    def log(self) -> list[dict]:
        """All committed log entries, oldest first."""
        return [json.loads(self._entry_path(n).read_text()) for n in self._entry_numbers()]

    def committed_lsn(self) -> int:
        """End LSN of the last committed transaction, or 0 for an empty lake."""
        numbers = self._entry_numbers()
        if not numbers:
            return 0
        return json.loads(self._entry_path(numbers[-1]).read_text())["last_end_lsn"]

    def data_files(self, table: Optional[str] = None) -> list[DataFile]:
        files = []
        for entry in self.log():
            for f in entry["files"]:
                if table is None or f["table"] == table:
                    files.append(DataFile(**f))
        return files

    def tables(self) -> list[str]:
        return sorted({f.table for f in self.data_files()})

    def read_changelog(self, table: str) -> pa.Table:
        """Every change recorded for ``table``, in commit order."""
        files = self.data_files(table)
        if not files:
            raise KeyError(f"no data for table {table!r}")
        parts = [pq.read_table(self.root / f.path) for f in files]
        combined = pa.concat_tables(parts, promote_options="permissive")
        return combined.sort_by([("_lsn", "ascending"), ("_seq", "ascending")])

    def latest_columns(self, table: str) -> list:
        """Postgres column descriptions from the newest file of ``table``."""
        files = self.data_files(table)
        if not files:
            raise KeyError(f"no data for table {table!r}")
        return files[-1].columns

    # -- writing -----------------------------------------------------------

    def commit(self, transactions: Iterable[Transaction]) -> dict:
        """Durably and atomically append a batch of transactions."""
        txns = list(transactions)
        if not txns:
            raise ValueError("nothing to commit")
        previous = self.committed_lsn()
        if txns[0].end_lsn <= previous:
            raise ValueError(
                f"transaction ending at {format_lsn(txns[0].end_lsn)} is already committed"
            )

        files = [self._write_group(rel, rows) for rel, rows in self._group(txns).items()]
        crash_point("after_data_files")

        numbers = self._entry_numbers()
        entry = {
            "version": 1,
            "seq": (numbers[-1] + 1) if numbers else 1,
            "committed_at": datetime.now(timezone.utc).isoformat(),
            "first_lsn": txns[0].end_lsn,
            "last_end_lsn": txns[-1].end_lsn,
            "last_end_lsn_text": format_lsn(txns[-1].end_lsn),
            "transactions": len(txns),
            "files": [f.__dict__ for f in files],
        }
        self._publish(entry)
        crash_point("after_log_commit")
        return entry

    def _group(self, txns: list[Transaction]) -> dict:
        groups: dict = defaultdict(list)
        for txn in txns:
            for change in txn.changes:
                groups[change.relation].append((txn, change))
        return groups

    def _write_group(self, relation: po.Relation, rows: list) -> DataFile:
        cols = relation.columns
        types = [column_type(c.type_oid, c.type_mod) for c in cols]
        data: dict = {c.name: [] for c in cols}
        meta: dict = {name: [] for name in META_COLUMNS}

        for txn, change in rows:
            unchanged = []
            for col, ctype, value in zip(cols, types, change.values or (None,) * len(cols)):
                if value is po.UNCHANGED_TOAST:
                    unchanged.append(col.name)
                    value = None
                elif value is not None:
                    try:
                        value = ctype.parse(value)
                    except ValueError as exc:
                        raise ValueError(
                            f"{relation.qualified_name}.{col.name}: cannot convert {value!r}: {exc}"
                        ) from exc
                data[col.name].append(value)
            meta["_op"].append(change.op)
            meta["_lsn"].append(txn.end_lsn)
            meta["_seq"].append(change.seq)
            meta["_xid"].append(txn.xid)
            meta["_commit_ts"].append(txn.commit_ts)
            meta["_unchanged_toast"].append(unchanged or None)

        schema = pa.schema(
            [pa.field(c.name, t.arrow) for c, t in zip(cols, types)] + META_FIELDS,
            metadata={
                PARQUET_META_TABLE: relation.qualified_name.encode(),
                PARQUET_META_COLUMNS: json.dumps(_columns_json(relation)).encode(),
            },
        )
        table = pa.Table.from_pydict({**data, **meta}, schema=schema)

        lsns = meta["_lsn"]
        table_dir = self.root / relation.qualified_name / "data"
        table_dir.mkdir(parents=True, exist_ok=True)
        name = f"{min(lsns):016X}-{max(lsns):016X}-{uuid.uuid4().hex[:12]}.parquet"
        path = table_dir / name
        tmp = path.with_suffix(".parquet.tmp")
        pq.write_table(table, tmp)
        with open(tmp, "rb+") as fh:
            os.fsync(fh.fileno())
        os.replace(tmp, path)
        _fsync_dir(table_dir)
        return DataFile(
            table=relation.qualified_name,
            path=str(path.relative_to(self.root)),
            rows=table.num_rows,
            min_lsn=min(lsns),
            max_lsn=max(lsns),
            columns=_columns_json(relation),
        )

    def _publish(self, entry: dict) -> None:
        self.log_dir.mkdir(parents=True, exist_ok=True)
        final = self._entry_path(entry["seq"])
        tmp = self.log_dir / f".{entry['seq']}.{uuid.uuid4().hex}.tmp"
        with open(tmp, "w") as fh:
            json.dump(entry, fh, indent=2)
            fh.flush()
            os.fsync(fh.fileno())
        try:
            os.link(tmp, final)  # atomic, and fails if the entry already exists
        except FileExistsError:
            raise ConcurrentCommitError(f"log entry {entry['seq']} already exists") from None
        finally:
            tmp.unlink()
        _fsync_dir(self.log_dir)

    # -- housekeeping ------------------------------------------------------

    def cleanup_orphans(self) -> list[Path]:
        """Delete data and temp files that no committed log entry references."""
        if not self.root.exists():
            return []
        referenced = {self.root / f.path for f in self.data_files()}
        removed = []
        for path in self.root.glob("*/data/*"):
            if path not in referenced:
                path.unlink()
                removed.append(path)
        if self.log_dir.exists():
            for path in self.log_dir.glob(".*.tmp"):
                path.unlink()
                removed.append(path)
        return removed
