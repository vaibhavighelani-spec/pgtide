"""Command line interface: ``pgtide setup | run | verify | log | teardown``."""

from __future__ import annotations

import argparse
import json
import logging
import sys

from . import stream
from .engine import Engine
from .lake import Lake
from .lsn import format_lsn
from .verify import verify_table


def _common(p: argparse.ArgumentParser, lake: bool = False, slot: bool = False) -> None:
    p.add_argument("--dsn", required=True, help="Postgres connection string")
    if slot:
        p.add_argument("--slot", default="pgtide", help="replication slot name")
        p.add_argument("--publication", default="pgtide", help="publication name")
    if lake:
        p.add_argument("--lake", required=True, help="lake root directory")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="pgtide", description="Postgres CDC to a Parquet lake")
    parser.add_argument("-v", "--verbose", action="store_true")
    sub = parser.add_subparsers(dest="command", required=True)

    p = sub.add_parser("setup", help="create the publication and replication slot")
    _common(p, slot=True)
    p.add_argument("--tables", help="comma-separated schema.table list (default: all tables)")

    p = sub.add_parser("run", help="stream changes into the lake")
    _common(p, lake=True, slot=True)
    p.add_argument("--batch-changes", type=int, default=10_000)
    p.add_argument("--flush-interval", type=float, default=5.0, help="seconds")
    p.add_argument("--until-caught-up", action="store_true", help="stop once the lake has every change committed before start")
    p.add_argument("--max-seconds", type=float)
    p.add_argument("--json", action="store_true", help="print run statistics as JSON")

    p = sub.add_parser("verify", help="compare the lake with the source tables")
    _common(p, lake=True)
    p.add_argument("--table", action="append", help="schema.table (repeatable; default: all)")

    p = sub.add_parser("log", help="show the lake's commit log")
    p.add_argument("--lake", required=True)

    p = sub.add_parser("teardown", help="drop the replication slot and publication")
    _common(p, slot=True)
    return parser


def main(argv=None) -> int:
    args = build_parser().parse_args(argv)
    logging.basicConfig(
        level=logging.INFO if args.verbose else logging.WARNING,
        format="%(asctime)s %(levelname)s %(message)s",
    )

    if args.command == "setup":
        tables = args.tables.split(",") if args.tables else None
        for line in stream.setup(args.dsn, args.slot, args.publication, tables) or ["already set up"]:
            print(line)
        return 0

    if args.command == "teardown":
        for line in stream.teardown(args.dsn, args.slot, args.publication):
            print(line)
        return 0

    if args.command == "run":
        engine = Engine(
            args.dsn, args.slot, args.publication, Lake(args.lake),
            batch_changes=args.batch_changes, flush_interval=args.flush_interval,
        )
        try:
            stats = engine.run(until_caught_up=args.until_caught_up, max_seconds=args.max_seconds)
        except KeyboardInterrupt:
            return 130
        if args.json:
            print(json.dumps(stats.as_dict()))
        else:
            print(
                f"committed {stats.transactions_committed} transactions "
                f"({stats.changes_written} changes) in {stats.lake_commits} lake commits; "
                f"skipped {stats.transactions_skipped} already-committed; lake at {stats.committed_lsn}"
            )
        return 0

    if args.command == "verify":
        lake = Lake(args.lake)
        reports = [verify_table(args.dsn, lake, t) for t in (args.table or lake.tables())]
        for r in reports:
            print(r.summary())
            for key, col, src, got in r.mismatched[:10]:
                print(f"  {key} {col}: source={src!r} lake={got!r}")
        return 0 if all(r.ok for r in reports) else 1

    if args.command == "log":
        for e in Lake(args.lake).log():
            rows = sum(f["rows"] for f in e["files"])
            print(
                f"#{e['seq']:<6} {e['committed_at']}  up to {format_lsn(e['last_end_lsn']):>14}  "
                f"{e['transactions']} txns, {rows} changes, {len(e['files'])} files"
            )
        return 0
    return 2


if __name__ == "__main__":
    sys.exit(main())
