"""Command line: python -m labtwin_lake {consume,gold,stats} ..."""
from __future__ import annotations

import argparse
import json

from .consumer import Consumer
from .query import build_gold, connect


def main() -> None:
    ap = argparse.ArgumentParser(prog="labtwin_lake")
    sub = ap.add_subparsers(dest="cmd", required=True)
    c = sub.add_parser("consume", help="event log -> bronze/silver/quarantine")
    c.add_argument("log")
    c.add_argument("--lake", required=True)
    c.add_argument("--batch", type=int, default=200_000)
    c.add_argument("--follow", action="store_true", help="keep polling a growing .jsonl file")
    c.add_argument("--idle-exit", type=float, default=5.0)
    g = sub.add_parser("gold", help="build gold tables from silver")
    g.add_argument("--lake", required=True)
    s = sub.add_parser("stats", help="row counts and checkpoint")
    s.add_argument("--lake", required=True)
    a = ap.parse_args()

    if a.cmd == "consume":
        def show(st):
            print(f"batch {st.batch}: {st.lines} lines, {dict(st.by_table)}, {st.quarantined} quarantined, {st.seconds:.2f}s")
        Consumer(a.lake).consume(a.log, batch_lines=a.batch, follow=a.follow, idle_exit_s=a.idle_exit, on_batch=show)
    elif a.cmd == "gold":
        print(build_gold(a.lake))
    else:
        con = connect(a.lake)
        tables = [r[0] for r in con.execute("SELECT view_name FROM duckdb_views() WHERE NOT internal").fetchall()]
        print({t: con.execute(f"SELECT count(*) FROM {t}").fetchone()[0] for t in tables})
        print(json.dumps(json.loads((__import__("pathlib").Path(a.lake) / "_state" / "checkpoint.json").read_text()), indent=2))


if __name__ == "__main__":
    main()
