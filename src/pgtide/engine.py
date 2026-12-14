"""The replication loop: stream -> transactions -> batched lake commits."""

from __future__ import annotations

import logging
import time
import uuid
from dataclasses import asdict, dataclass

from . import pgoutput as po
from .lake import Lake
from .lsn import format_lsn
from .stream import SYNC_PREFIX, ReplicationStream, emit_sync_marker
from .txn import TransactionAssembler

log = logging.getLogger("pgtide")


@dataclass
class RunStats:
    transactions_committed: int = 0
    transactions_skipped: int = 0
    changes_written: int = 0
    lake_commits: int = 0
    orphans_removed: int = 0
    start_lsn: str = "0/0"
    committed_lsn: str = "0/0"

    def as_dict(self) -> dict:
        return asdict(self)


class Engine:
    def __init__(
        self,
        dsn: str,
        slot: str,
        publication: str,
        lake: Lake,
        batch_changes: int = 10_000,
        flush_interval: float = 5.0,
    ):
        self.dsn = dsn
        self.lake = lake
        self.stream = ReplicationStream(dsn, slot, publication)
        self.batch_changes = batch_changes
        self.flush_interval = flush_interval

    def run(self, until_caught_up: bool = False, max_seconds: float | None = None) -> RunStats:
        stats = RunStats()
        stats.orphans_removed = len(self.lake.cleanup_orphans())
        committed = self.lake.committed_lsn()
        stats.start_lsn = stats.committed_lsn = format_lsn(committed)

        assembler = TransactionAssembler()
        pending: list = []
        pending_changes = 0
        batch_started = 0.0
        deadline = time.monotonic() + max_seconds if max_seconds else None

        self.stream.start(committed)
        log.info("streaming from %s", format_lsn(committed))
        sync_token = None
        if until_caught_up:
            sync_token = uuid.uuid4().hex
            emit_sync_marker(self.dsn, sync_token)

        def flush() -> None:
            nonlocal committed, pending, pending_changes
            entry = self.lake.commit(pending)
            committed = entry["last_end_lsn"]
            self.stream.confirm(committed)
            stats.lake_commits += 1
            stats.transactions_committed += len(pending)
            stats.changes_written += pending_changes
            stats.committed_lsn = format_lsn(committed)
            log.info(
                "committed %d transactions (%d changes) up to %s",
                len(pending), pending_changes, stats.committed_lsn,
            )
            pending, pending_changes = [], 0

        try:
            while True:
                if deadline and time.monotonic() > deadline:
                    break
                raw = self.stream.read(timeout=0.5)
                if raw is not None:
                    msg = po.decode(raw.payload)
                    if (
                        sync_token
                        and isinstance(msg, po.LogicalMessage)
                        and msg.prefix == SYNC_PREFIX
                        and msg.content.decode() == sync_token
                    ):
                        if pending:
                            flush()
                        break
                    txn = assembler.feed(msg)
                    if txn is not None:
                        if txn.end_lsn <= committed:
                            # Postgres resends anything we hadn't confirmed when
                            # we last stopped. The lake already has it.
                            stats.transactions_skipped += 1
                        else:
                            if not pending:
                                batch_started = time.monotonic()
                            pending.append(txn)
                            pending_changes += len(txn.changes)
                if pending and (
                    pending_changes >= self.batch_changes
                    or time.monotonic() - batch_started >= self.flush_interval
                    or (raw is None and not assembler.in_transaction)
                ):
                    flush()
        finally:
            self.stream.close()
        return stats
