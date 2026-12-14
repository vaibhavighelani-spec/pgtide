import json
import os
import subprocess
import sys
from datetime import datetime, timezone

import pytest

from pgtide import pgoutput as po
from pgtide.lake import ConcurrentCommitError, Lake
from pgtide.txn import Change, Transaction

TS = datetime(2026, 1, 1, tzinfo=timezone.utc)
REL = po.Relation(
    1, "public", "items", "d",
    (po.Column("id", 23, -1, True), po.Column("name", 25, -1, False)),
)
REL_V2 = po.Relation(1, "public", "items", "d", REL.columns + (po.Column("qty", 23, -1, False),))


def txn(end_lsn, *changes, xid=1):
    t = Transaction(xid, TS, end_lsn - 1, end_lsn - 1, end_lsn)
    for i, (op, rel, values) in enumerate(changes):
        t.changes.append(Change(op, rel, values, i))
    return t


def test_commit_and_read_back(tmp_path):
    lake = Lake(tmp_path)
    assert lake.committed_lsn() == 0
    lake.commit([txn(10, ("I", REL, ("1", "a"))), txn(20, ("U", REL, ("1", po.UNCHANGED_TOAST)))])
    assert lake.committed_lsn() == 20
    rows = lake.read_changelog("public.items").to_pylist()
    assert [(r["_op"], r["id"], r["name"], r["_unchanged_toast"]) for r in rows] == [
        ("I", 1, "a", None),
        ("U", 1, None, ["name"]),
    ]


def test_schema_versions_are_merged_on_read(tmp_path):
    lake = Lake(tmp_path)
    lake.commit([txn(10, ("I", REL, ("1", "a")), ("I", REL_V2, ("2", "b", "5")))])
    assert len(lake.data_files()) == 2
    rows = lake.read_changelog("public.items").to_pylist()
    assert [(r["id"], r["qty"]) for r in rows] == [(1, None), (2, 5)]
    assert [c["name"] for c in lake.latest_columns("public.items")] == ["id", "name", "qty"]


def test_recommitting_old_lsn_is_refused(tmp_path):
    lake = Lake(tmp_path)
    lake.commit([txn(10, ("I", REL, ("1", "a")))])
    with pytest.raises(ValueError):
        lake.commit([txn(10, ("I", REL, ("1", "a")))])


def test_concurrent_writer_cannot_claim_the_same_entry(tmp_path):
    lake = Lake(tmp_path)
    lake.commit([txn(10, ("I", REL, ("1", "a")))])
    # Simulate another writer that already took entry #2.
    (lake.log_dir / f"{2:020d}.json").write_text(json.dumps({"seq": 2, "last_end_lsn": 15, "files": []}))
    other = Lake(tmp_path)
    other._entry_numbers = lambda: [1]  # this writer still believes #1 is the latest
    with pytest.raises(ConcurrentCommitError):
        other.commit([txn(20, ("I", REL, ("2", "b")))])
    assert not list(lake.log_dir.glob(".*.tmp"))


def test_crash_before_log_entry_leaves_only_orphans(tmp_path):
    script = (
        "import sys; sys.path[:0] = sys.argv[2:]\n"
        "from test_lake import Lake, txn, REL\n"
        "Lake(sys.argv[1]).commit([txn(10, ('I', REL, ('1', 'a')))])\n"
    )
    env = dict(os.environ, PGTIDE_CRASH_POINT="after_data_files")
    here = os.path.dirname(__file__)
    src = os.path.join(here, "..", "src")
    proc = subprocess.run([sys.executable, "-c", script, str(tmp_path), here, src], env=env)
    assert proc.returncode == 17

    lake = Lake(tmp_path)
    assert lake.committed_lsn() == 0
    assert list(tmp_path.glob("*/data/*.parquet"))  # the file was written...
    removed = lake.cleanup_orphans()
    assert len(removed) == 1  # ...but nobody references it, so it goes
    lake.commit([txn(10, ("I", REL, ("1", "a")))])
    assert lake.read_changelog("public.items").num_rows == 1


def test_bad_value_names_the_column(tmp_path):
    rel = po.Relation(1, "public", "d", "d", (po.Column("day", 1082, -1, True),))
    with pytest.raises(ValueError, match="public.d.day"):
        Lake(tmp_path).commit([txn(10, ("I", rel, ("infinity",)))])
