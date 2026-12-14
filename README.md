# pgtide

[![CI](https://github.com/YOUR_GITHUB_USERNAME/pgtide/actions/workflows/ci.yml/badge.svg)](https://github.com/YOUR_GITHUB_USERNAME/pgtide/actions/workflows/ci.yml)

**Exactly-once change data capture from Postgres into an open lakehouse.**

pgtide reads Postgres' logical replication stream and lands every insert,
update, delete and truncate as Parquet files with an atomic commit log. Kill
it at any moment, restart it, and the lake still holds every committed
transaction exactly once. A built-in verifier proves it by replaying the lake
and comparing the result row by row with the live source table.

The long-term goal is a small, auditable alternative to the usual
Debezium + Kafka + Spark + Iceberg stack for teams that want Postgres data in a
lakehouse (queryable from Spark, Trino, DuckDB or Snowflake) without running
four distributed systems to get it.

## Status

Early, but the core loop works and is tested end to end against a real
Postgres server (CI targets 14, 16 and 17). See the [roadmap](#roadmap) for what comes next.

| Works today | Not yet |
|---|---|
| pgoutput protocol decoder (v1), written from the spec | Initial snapshot of existing rows (milestone 2) |
| Inserts, updates, deletes, truncates, primary-key changes | Compaction, current-state tables (milestones 3–4) |
| Unchanged TOAST values tracked and carried forward | Iceberg metadata, object storage (milestones 5–6) |
| Schema changes (one Parquet schema per table version) | Transactions larger than memory (milestone 7) |
| Atomic multi-table commits, crash-safe restarts | |
| Typed columns: ints, floats, numeric(p,s), dates, timestamps, bytea, json, uuid, … | |
| `verify`: replay the lake and diff it against Postgres | |

## Quick start

```bash
docker compose up -d                       # Postgres 16 with wal_level=logical
pip install -e ".[dev]"
DSN="host=localhost user=postgres password=postgres dbname=postgres"

psql "$DSN" -c "CREATE TABLE accounts (id serial PRIMARY KEY, owner text, balance numeric(14,2))"
pgtide setup --dsn "$DSN" --tables public.accounts   # publication + replication slot

psql "$DSN" -c "INSERT INTO accounts (owner, balance) SELECT 'u'||g, g*10 FROM generate_series(1,1000) g"
psql "$DSN" -c "UPDATE accounts SET balance = balance - 5 WHERE id < 300"

pgtide run    --dsn "$DSN" --lake ./lake --until-caught-up
pgtide log    --lake ./lake
pgtide verify --dsn "$DSN" --lake ./lake
# OK public.accounts: source=1000 lake=1000 missing=0 unexpected=0 mismatched=0
```

Without `--until-caught-up`, `run` streams continuously and commits a batch
every `--batch-changes` changes or `--flush-interval` seconds.

Note: until the snapshot milestone lands, pgtide captures changes made *after*
`setup` creates the replication slot. `verify` will (correctly) report rows
that existed before then as missing.

## How it works

```
 Postgres WAL ──pgoutput──▶ decoder ──▶ transaction assembler ──▶ batcher ──▶ lake commit
      ▲                                                                          │
      └──────────────── confirm LSN only after the commit is durable ◀────────────┘
```

1. **Decode.** `pgoutput.py` parses the binary protocol (Begin, Relation,
   Insert, Update, Delete, Truncate, Commit, logical messages) into immutable
   records. No dependency on wal2json or any server plugin beyond what ships
   with Postgres.
2. **Assemble.** `txn.py` groups changes into whole transactions. Each change
   keeps the exact column layout it was written under, so a schema change in
   the middle of a transaction is handled correctly. An update that changes
   the primary key becomes a delete of the old key plus an insert.
3. **Commit.** `lake.py` writes one Parquet file per (table, schema version),
   fsyncs it, then publishes the next numbered log entry with an atomic
   `link()` that can't overwrite a competing writer's entry. Files that no log
   entry names are invisible and get cleaned up on the next start.
4. **Acknowledge.** Only after the log entry is durable does pgtide confirm the
   LSN to Postgres, letting the server recycle WAL.

**Why this is exactly-once.** The commit log's last `end_lsn` is the
checkpoint. If pgtide dies after writing the lake but before confirming,
Postgres resends those transactions on restart; pgtide asks to resume from its
own checkpoint and also drops any transaction at or below it. If pgtide dies
before the log entry exists, the half-written files are orphans and the
transactions simply arrive again. Both crash points are exercised by the
integration tests via fault injection (`PGTIDE_CRASH_POINT`).

**Knowing when it's caught up.** `--until-caught-up` writes a
non-transactional logical message into the WAL at start-up
(`pg_logical_emit_message`). When the stream delivers that marker, every
transaction committed before it has been delivered too. No guessing from
timeouts.

### Lake layout

```
lake/
  public.accounts/data/00000000017AF638-00000000017B0120-fe039e8398c5.parquet
  _pgtide/log/00000000000000000001.json
```

Each Parquet row is one change, with the table's columns plus:

| column | meaning |
|---|---|
| `_op` | `I`, `U`, `D` or `T` |
| `_lsn` | commit end LSN of the source transaction |
| `_seq` | position of the change inside its transaction |
| `_xid` | source transaction id |
| `_commit_ts` | source commit time (UTC) |
| `_unchanged_toast` | columns Postgres didn't resend because their TOAST value didn't change |

`(_lsn, _seq)` is a unique, totally ordered key for every change.

## Development

```bash
docker compose up -d
export PGTIDE_TEST_DSN="host=localhost user=postgres password=postgres dbname=postgres"
pytest -v
```

Unit tests (protocol decoding, type parsing, transaction assembly, the commit
protocol including a real crash in a subprocess) run without Postgres.
Integration tests run the CLI as a subprocess against a real server and finish
with `verify`. CI runs the whole suite on several Python and Postgres
versions.

## Roadmap

1. **Change-log capture** ✅ protocol decoder, crash-safe commit log, verifier.
2. **Initial snapshot with a clean hand-off.** Create the slot with
   `EXPORT_SNAPSHOT`, copy existing rows in parallel chunks under that
   snapshot, and start streaming at exactly the slot's consistent point, so
   nothing is missed or doubled. Resumable if interrupted.
3. **Current-state tables.** Merge-on-read views of the latest row per key,
   with delete files rather than rewrites, and `--as-of <lsn|timestamp>` time
   travel.
4. **Compaction and expiry.** Background rewriting of small files and old
   versions that never blocks the streaming writer.
5. **Apache Iceberg metadata.** Emit real Iceberg snapshots and manifests so
   Spark, Trino, DuckDB and Snowflake external tables read the lake directly.
6. **Object storage.** S3/MinIO support. S3 has no atomic rename, so the
   commit uses conditional writes (`If-None-Match`) instead.
7. **Big transactions.** Spill to disk instead of buffering in memory; move to
   protocol v2 streaming of in-progress transactions.
8. **Schema-evolution fidelity.** `ADD COLUMN ... DEFAULT` back-fills existing
   rows without writing WAL, so the lake can't see it; capture DDL through
   event triggers and apply it to history correctly.
9. **Performance.** Binary protocol, vectorised decoding, and a reproducible
   benchmark harness with published throughput and lag numbers.
10. **Chaos testing.** Random process kills, Postgres restarts and network
    faults, run for hours, with `verify` as the oracle.

## Known limitations

- Tables need a primary key (or a replica identity index) for `verify` and,
  later, for current-state tables.
- Types without a dedicated mapping (arrays, ranges, intervals, enums, …) are
  stored as their Postgres text form, which is lossless but untyped.
- `numeric` NaN/Infinity and `infinity` dates can't be represented in Arrow,
  so they are rejected with an error naming the column rather than silently
  changed.
- Column names starting with `_` that clash with the metadata columns above
  aren't handled yet.

## License

MIT
