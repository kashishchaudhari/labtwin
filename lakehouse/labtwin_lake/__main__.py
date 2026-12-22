"""Command line: python -m labtwin_lake {consume,consume-kafka,gold,dataset,stats} ..."""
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
    k = sub.add_parser("consume-kafka", help="broker topics -> bronze/silver/quarantine")
    k.add_argument("--bootstrap", default="localhost:19092")
    k.add_argument("--group", default="labtwin-lake")
    k.add_argument("--prefix", default="")
    k.add_argument("--lake", required=True)
    k.add_argument("--batch", type=int, default=5_000)
    k.add_argument("--follow", action="store_true", help="keep consuming as new events arrive")
    k.add_argument("--idle-exit", type=float, default=30.0)
    k.add_argument("--max-wait", type=float, default=0.2, help="close a micro-batch after this many seconds")
    g = sub.add_parser("gold", help="build gold tables from silver")
    g.add_argument("--lake", required=True)
    d = sub.add_parser("dataset", help="snapshot a versioned dataset (features or runs)")
    d.add_argument("--lake", required=True)
    d.add_argument("--name", default="features", choices=["features", "runs"])
    d.add_argument("--tenant", default="dev")
    d.add_argument("--all-tenants", action="store_true")
    s = sub.add_parser("stats", help="row counts and checkpoint")
    s.add_argument("--lake", required=True)
    a = ap.parse_args()

    def show(st):
        print(f"batch {st.batch}: {st.lines} lines, {dict(st.by_table)}, {st.quarantined} quarantined, {st.seconds:.2f}s")

    if a.cmd == "consume":
        Consumer(a.lake).consume(a.log, batch_lines=a.batch, follow=a.follow, idle_exit_s=a.idle_exit, on_batch=show)
    elif a.cmd == "consume-kafka":
        from .kafka_source import KafkaSource
        src = KafkaSource(a.bootstrap, group=a.group, prefix=a.prefix, max_wait_s=a.max_wait, wait_for_topics_s=60)
        try:
            Consumer(a.lake).consume(src, batch_lines=a.batch, follow=a.follow, idle_exit_s=a.idle_exit, on_batch=show)
        finally:
            src.close()
    elif a.cmd == "dataset":
        from .datasets import create_version
        m, created = create_version(a.lake, a.name, a.tenant, scope_by_tenant=not a.all_tenants)
        print(("created " if created else "unchanged, latest is ") + m["id"], m["rows"], "rows", m["content_sha256"][:16])
    elif a.cmd == "gold":
        print(build_gold(a.lake))
    else:
        con = connect(a.lake)
        tables = [r[0] for r in con.execute("SELECT view_name FROM duckdb_views() WHERE NOT internal").fetchall()]
        print({t: con.execute(f"SELECT count(*) FROM {t}").fetchone()[0] for t in tables})
        print(json.dumps(json.loads((__import__("pathlib").Path(a.lake) / "_state" / "checkpoint.json").read_text()), indent=2))


if __name__ == "__main__":
    main()
