"""End-to-end tests against a real Postgres with wal_level=logical.

Set PGTIDE_TEST_DSN to run them, e.g.
    PGTIDE_TEST_DSN="host=localhost port=5432 user=postgres password=postgres dbname=postgres"
"""

import json
import os
import subprocess
import sys
import uuid

import psycopg2
import pytest

from pgtide.lake import Lake
from pgtide.verify import materialize, verify_table

DSN = os.environ.get("PGTIDE_TEST_DSN")
pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(not DSN, reason="set PGTIDE_TEST_DSN to run integration tests"),
]
SRC = os.path.join(os.path.dirname(__file__), "..", "src")


class Env:
    def __init__(self, tmp_path):
        tag = uuid.uuid4().hex[:8]
        self.schema = f"t_{tag}"
        self.slot = f"pgtide_test_{tag}"
        self.publication = f"pgtide_test_{tag}"
        self.lake_dir = tmp_path / "lake"
        self.conn = psycopg2.connect(DSN)
        self.conn.autocommit = True

    def sql(self, statement, params=None):
        with self.conn.cursor() as cur:
            cur.execute(statement.replace("S.", f"{self.schema}."), params)

    def setup(self, *ddl):
        self.sql(f"CREATE SCHEMA {self.schema}")
        for statement in ddl:
            self.sql(statement)
        self.cli("setup", "--slot", self.slot, "--publication", self.publication,
                 "--tables", ",".join(self.tables()))

    def tables(self):
        with self.conn.cursor() as cur:
            cur.execute("SELECT table_name FROM information_schema.tables WHERE table_schema = %s ORDER BY 1",
                        (self.schema,))
            return [f"{self.schema}.{r[0]}" for r in cur.fetchall()]

    def cli(self, *args, env=None, expect=0):
        proc = subprocess.run(
            [sys.executable, "-m", "pgtide", args[0], "--dsn", DSN, *args[1:]],
            env={**os.environ, "PYTHONPATH": SRC, **(env or {})},
            capture_output=True, text=True, timeout=120,
        )
        assert proc.returncode == expect, proc.stderr + proc.stdout
        return proc.stdout

    def run(self, env=None, expect=0, batch_changes=10_000):
        out = self.cli("run", "--slot", self.slot, "--publication", self.publication,
                       "--lake", str(self.lake_dir), "--until-caught-up", "--json",
                       "--batch-changes", str(batch_changes), "--max-seconds", "60",
                       env=env, expect=expect)
        return json.loads(out) if expect == 0 else None

    @property
    def lake(self):
        return Lake(self.lake_dir)

    def assert_verified(self):
        for table in self.lake.tables():
            report = verify_table(DSN, self.lake, table)
            assert report.ok, (report.summary(), report.mismatched[:5])

    def close(self):
        self.cli("teardown", "--slot", self.slot, "--publication", self.publication)
        self.sql(f"DROP SCHEMA {self.schema} CASCADE")
        self.conn.close()


@pytest.fixture
def env(tmp_path):
    e = Env(tmp_path)
    yield e
    e.close()


def test_inserts_updates_deletes_roundtrip(env):
    env.setup("CREATE TABLE S.orders (id int PRIMARY KEY, customer text, amount numeric(12,2), placed timestamptz)")
    env.sql("INSERT INTO S.orders SELECT g, 'c' || g % 7, g * 1.25, now() FROM generate_series(1, 500) g")
    env.sql("UPDATE S.orders SET amount = amount + 1 WHERE id % 5 = 0")
    env.sql("DELETE FROM S.orders WHERE id % 11 = 0")
    env.sql("BEGIN; INSERT INTO S.orders VALUES (1000, 'x', 1, now()); UPDATE S.orders SET customer = 'y' WHERE id = 1000; COMMIT")

    stats = env.run()
    assert stats["changes_written"] == 500 + 100 + 45 + 2
    env.assert_verified()


def test_incremental_runs_pick_up_where_they_left_off(env):
    env.setup("CREATE TABLE S.events (id bigint PRIMARY KEY, kind text)")
    env.sql("INSERT INTO S.events SELECT g, 'a' FROM generate_series(1, 100) g")
    first = env.run()
    env.sql("INSERT INTO S.events SELECT g, 'b' FROM generate_series(101, 150) g")
    env.sql("UPDATE S.events SET kind = 'c' WHERE id <= 10")
    second = env.run()
    assert second["changes_written"] == 60
    assert second["transactions_skipped"] == 0
    assert len(env.lake.log()) >= 2
    third = env.run()
    assert third["changes_written"] == 0
    env.assert_verified()


def test_small_batches_split_into_many_commits(env):
    env.setup("CREATE TABLE S.t (id int PRIMARY KEY)")
    for i in range(20):
        env.sql("INSERT INTO S.t VALUES (%s)", (i,))
    stats = env.run(batch_changes=3)
    assert stats["lake_commits"] >= 6
    env.assert_verified()


def test_primary_key_change(env):
    env.setup("CREATE TABLE S.t (id int PRIMARY KEY, v text)")
    env.sql("INSERT INTO S.t VALUES (1, 'one'), (2, 'two')")
    env.sql("UPDATE S.t SET id = 10 WHERE id = 1")
    env.run()
    ops = [(r["_op"], r["id"]) for r in env.lake.read_changelog(f"{env.schema}.t").to_pylist()]
    assert ops[-2:] == [("D", 1), ("I", 10)]
    env.assert_verified()


def test_unchanged_toast_values_are_carried_forward(env):
    env.setup("CREATE TABLE S.docs (id int PRIMARY KEY, body text, views int)")
    # md5 chains don't compress, so the value really is stored out of line.
    env.sql("INSERT INTO S.docs SELECT 1, string_agg(md5(g::text), '') FROM generate_series(1, 2000) g")
    env.sql("UPDATE S.docs SET views = 5 WHERE id = 1")
    env.sql("UPDATE S.docs SET id = 2 WHERE id = 1")
    env.run()
    rows = env.lake.read_changelog(f"{env.schema}.docs").to_pylist()
    assert any(r["_unchanged_toast"] == ["body"] for r in rows)
    _, state = materialize(env.lake, f"{env.schema}.docs")
    assert len(state[(2,)]["body"]) == 64000
    env.assert_verified()


def test_truncate(env):
    env.setup("CREATE TABLE S.t (id int PRIMARY KEY)")
    env.sql("INSERT INTO S.t SELECT generate_series(1, 10)")
    env.sql("TRUNCATE S.t")
    env.sql("INSERT INTO S.t VALUES (42)")
    env.run()
    env.assert_verified()


def test_added_and_dropped_columns(env):
    env.setup("CREATE TABLE S.t (id int PRIMARY KEY, a text, b text)")
    env.sql("INSERT INTO S.t VALUES (1, 'a1', 'b1')")
    env.sql("ALTER TABLE S.t ADD COLUMN c int")
    env.sql("INSERT INTO S.t VALUES (2, 'a2', 'b2', 7)")
    env.sql("ALTER TABLE S.t DROP COLUMN b")
    env.sql("UPDATE S.t SET a = 'changed' WHERE id = 1")
    env.run()
    assert len(env.lake.data_files(f"{env.schema}.t")) == 3  # one file per schema version
    env.assert_verified()


def test_many_types_roundtrip(env):
    env.setup("""CREATE TABLE S.types (
        id uuid PRIMARY KEY, b bool, i2 smallint, i8 bigint, f4 real, f8 double precision,
        n numeric(20,6), nu numeric, d date, t time, ts timestamp, tz timestamptz,
        j jsonb, by bytea, vc varchar(10), ch char(3), arr int[])""")
    env.sql("""INSERT INTO S.types VALUES
        (gen_random_uuid(), true, -32768, 9223372036854775807, 3.4028235e38, 1e-300,
         12345678901234.567891, 1e40, '2024-02-29', '23:59:59.999999', '1999-12-31 23:59:59.5',
         '2024-06-01 12:00:00+05:30', '{"k": [1, 2]}', '\\xdeadbeef', 'hello', 'ab', '{1,2,3}'),
        (gen_random_uuid(), null, null, null, 'NaN', '-Infinity', null, null, null, null, null,
         null, null, null, null, null, null)""")
    env.run()
    env.assert_verified()


@pytest.mark.parametrize("crash_point", ["after_data_files", "after_log_commit"])
def test_exactly_once_across_crashes(env, crash_point):
    env.setup("CREATE TABLE S.t (id int PRIMARY KEY, v int)")
    env.sql("INSERT INTO S.t SELECT g, g FROM generate_series(1, 200) g")
    env.sql("UPDATE S.t SET v = v * 2 WHERE id <= 50")

    env.run(env={"PGTIDE_CRASH_POINT": crash_point}, expect=17)
    env.sql("INSERT INTO S.t VALUES (1000, 1)")  # more work arrives while we're down
    stats = env.run()

    if crash_point == "after_data_files":
        assert stats["orphans_removed"] >= 1
    # Three source transactions, each recorded in the log exactly once, even
    # though the slot never heard about the first commit before the crash.
    assert sum(e["transactions"] for e in env.lake.log()) == 3
    changelog = env.lake.read_changelog(f"{env.schema}.t")
    keys = list(zip(changelog["_lsn"].to_pylist(), changelog["_seq"].to_pylist()))
    assert len(keys) == len(set(keys)) == 251
    env.assert_verified()
