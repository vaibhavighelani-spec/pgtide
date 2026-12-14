"""Assembles the pgoutput message stream into whole transactions.

The protocol sends Begin, then the row changes, then Commit. Relation messages
describe a table's columns before its first change and again after any schema
change; we keep the latest description per relation id and attach it to every
change, so each change knows the exact schema it was written under.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from typing import Optional

from . import pgoutput as po

INSERT, UPDATE, DELETE, TRUNCATE = "I", "U", "D", "T"


@dataclass(frozen=True)
class Change:
    op: str  # one of I, U, D, T
    relation: po.Relation
    values: tuple  # one entry per relation column; None for T
    seq: int  # position of this change inside its transaction


@dataclass
class Transaction:
    xid: int
    commit_ts: datetime
    final_lsn: int
    commit_lsn: int = 0
    end_lsn: int = 0
    changes: list = field(default_factory=list)


class AssemblyError(RuntimeError):
    """The message stream is out of order (e.g. a change outside a transaction)."""


class TransactionAssembler:
    def __init__(self) -> None:
        self.relations: dict[int, po.Relation] = {}
        self._current: Optional[Transaction] = None

    @property
    def in_transaction(self) -> bool:
        return self._current is not None

    def feed(self, msg: po.Message) -> Optional[Transaction]:
        """Consume one message; return a transaction when its Commit arrives."""
        if isinstance(msg, po.Relation):
            self.relations[msg.relid] = msg
            return None
        if isinstance(msg, (po.TypeInfo, po.Origin, po.LogicalMessage)):
            return None
        if isinstance(msg, po.Begin):
            if self._current is not None:
                raise AssemblyError("Begin received inside an open transaction")
            self._current = Transaction(msg.xid, msg.commit_ts, msg.final_lsn)
            return None
        txn = self._current
        if txn is None:
            raise AssemblyError(f"{type(msg).__name__} received outside a transaction")
        if isinstance(msg, po.Commit):
            txn.commit_lsn, txn.end_lsn, txn.commit_ts = msg.commit_lsn, msg.end_lsn, msg.commit_ts
            self._current = None
            return txn
        if isinstance(msg, po.Insert):
            self._add(txn, INSERT, msg.relid, msg.new)
        elif isinstance(msg, po.Update):
            self._update(txn, msg)
        elif isinstance(msg, po.Delete):
            self._add(txn, DELETE, msg.relid, msg.old)
        elif isinstance(msg, po.Truncate):
            for relid in msg.relids:
                self._add(txn, TRUNCATE, relid, None)
        else:
            raise AssemblyError(f"unexpected message {msg!r}")
        return None

    def _relation(self, relid: int) -> po.Relation:
        try:
            return self.relations[relid]
        except KeyError:
            raise AssemblyError(f"change for relation {relid} before its Relation message") from None

    def _add(self, txn: Transaction, op: str, relid: int, values) -> None:
        rel = self._relation(relid)
        if values is not None and len(values) != len(rel.columns):
            raise AssemblyError(
                f"{rel.qualified_name}: tuple has {len(values)} values, relation has {len(rel.columns)} columns"
            )
        txn.changes.append(Change(op, rel, values, len(txn.changes)))

    def _update(self, txn: Transaction, msg: po.Update) -> None:
        rel = self._relation(msg.relid)
        if msg.old is not None:
            keys = rel.key_indexes
            if any(msg.old[i] != msg.new[i] for i in keys):
                # The row's identity changed. Record it as a delete of the old
                # key followed by an insert, so the change log stays a plain
                # sequence of keyed operations.
                self._add(txn, DELETE, msg.relid, msg.old)
                self._add(txn, INSERT, msg.relid, msg.new)
                return
        self._add(txn, UPDATE, msg.relid, msg.new)
