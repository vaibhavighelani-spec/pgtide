"""Thin wrapper around a psycopg2 logical replication connection."""

from __future__ import annotations

import select
from typing import Optional

import psycopg2
import psycopg2.extras
from psycopg2 import sql

# Pin the text formats that types.py parses.
SESSION_OPTIONS = "-c DateStyle=ISO,YMD -c TimeZone=UTC -c extra_float_digits=3 -c bytea_output=hex"

SYNC_PREFIX = "pgtide.sync"


class ReplicationStream:
    def __init__(self, dsn: str, slot: str, publication: str, status_interval: float = 10.0):
        self.dsn = dsn
        self.slot = slot
        self.publication = publication
        self.status_interval = status_interval
        self._conn = None
        self._cur = None

    def start(self, start_lsn: int = 0) -> None:
        """Start streaming. Postgres resumes from the later of ``start_lsn`` and
        the slot's confirmed position, so passing 0 is always safe."""
        self._conn = psycopg2.connect(
            self.dsn,
            connection_factory=psycopg2.extras.LogicalReplicationConnection,
            options=SESSION_OPTIONS,
        )
        self._cur = self._conn.cursor()
        self._cur.start_replication(
            slot_name=self.slot,
            decode=False,
            start_lsn=start_lsn,
            options={
                "proto_version": "1",
                "publication_names": self.publication,
                "messages": "true",
            },
            status_interval=self.status_interval,
        )

    def read(self, timeout: float):
        """Return the next replication message, or None after ``timeout`` idle seconds."""
        msg = self._cur.read_message()
        if msg is not None:
            return msg
        ready, _, _ = select.select([self._cur], [], [], timeout)
        if ready:
            return self._cur.read_message()
        return None

    def confirm(self, lsn: int) -> None:
        """Tell Postgres everything up to ``lsn`` is durable; it may recycle that WAL."""
        self._cur.send_feedback(write_lsn=lsn, flush_lsn=lsn, reply=True, force=True)

    def close(self) -> None:
        if self._conn is not None:
            self._conn.close()
            self._conn = self._cur = None


def emit_sync_marker(dsn: str, token: str) -> int:
    """Write a non-transactional logical message into the WAL.

    When the stream delivers it, every transaction committed before this call
    has already been delivered. That is how ``--until-caught-up`` knows when to
    stop without guessing from timeouts.
    """
    with psycopg2.connect(dsn) as conn, conn.cursor() as cur:
        cur.execute("SELECT pg_logical_emit_message(false, %s, %s)::text", (SYNC_PREFIX, token))
        return cur.fetchone()[0]


def setup(dsn: str, slot: str, publication: str, tables: Optional[list] = None) -> list[str]:
    """Create the publication and replication slot if they don't exist."""
    done = []
    conn = psycopg2.connect(dsn)
    conn.autocommit = True
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT 1 FROM pg_publication WHERE pubname = %s", (publication,))
            if cur.fetchone() is None:
                if tables:
                    targets = sql.SQL(", ").join(
                        sql.Identifier(*t.split(".", 1)) for t in tables
                    )
                    stmt = sql.SQL("CREATE PUBLICATION {} FOR TABLE {}").format(
                        sql.Identifier(publication), targets
                    )
                else:
                    stmt = sql.SQL("CREATE PUBLICATION {} FOR ALL TABLES").format(
                        sql.Identifier(publication)
                    )
                cur.execute(stmt)
                done.append(f"created publication {publication}")
            cur.execute("SELECT 1 FROM pg_replication_slots WHERE slot_name = %s", (slot,))
            if cur.fetchone() is None:
                cur.execute("SELECT pg_create_logical_replication_slot(%s, 'pgoutput')", (slot,))
                done.append(f"created replication slot {slot}")
    finally:
        conn.close()
    return done


def teardown(dsn: str, slot: str, publication: str) -> list[str]:
    done = []
    conn = psycopg2.connect(dsn)
    conn.autocommit = True
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = %s",
                (slot,),
            )
            if cur.rowcount:
                done.append(f"dropped replication slot {slot}")
            cur.execute(sql.SQL("DROP PUBLICATION IF EXISTS {}").format(sql.Identifier(publication)))
            done.append(f"dropped publication {publication} (if it existed)")
    finally:
        conn.close()
    return done
