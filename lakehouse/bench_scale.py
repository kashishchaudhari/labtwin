"""Scale benchmark: ingest a ~1M-reading event log, then time the queries a lab would run.

Usage: python lakehouse/bench_scale.py /tmp/labtwin_events.jsonl.gz /tmp/lake_scale
(generate the log first: node scripts/generate_events.mjs 1000000 /tmp/labtwin_events.jsonl.gz)
Writes results/scale_report.json and results/scale_report.md.
"""
from __future__ import annotations

import json
import shutil
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from labtwin_lake.consumer import Consumer  # noqa: E402
from labtwin_lake.query import build_gold, connect  # noqa: E402

ROOT = Path(__file__).resolve().parents[1]


def dir_bytes(p: Path) -> int:
    return sum(f.stat().st_size for f in p.rglob("*") if f.is_file())


def main(log: str, lake: str) -> None:
    log, lake = Path(log), Path(lake)
    shutil.rmtree(lake, ignore_errors=True)

    t0 = time.perf_counter()
    batches = Consumer(lake).consume(log, batch_lines=250_000)
    ingest_s = time.perf_counter() - t0
    t0 = time.perf_counter()
    gold = build_gold(lake)
    gold_s = time.perf_counter() - t0

    con = connect(lake)
    lines = sum(b.lines for b in batches)
    telemetry = con.execute("SELECT count(*) FROM telemetry").fetchone()[0]
    queries = {
        "Steady-state temperature and pressure for one run (lookup)":
            "SELECT channel, avg(value) FROM telemetry WHERE run_id = (SELECT min(run_id) FROM runs) GROUP BY channel",
        "Mean IR conversion per campaign (full scan + group by)":
            "SELECT campaign_id, avg(value) FROM telemetry WHERE channel = 'ir_conversion' GROUP BY campaign_id",
        "Pump C flow deviation vs command, every run (join + aggregate)":
            """SELECT t.run_id, avg(t.value) / any_value(c.q_c_ml_min) - 1 AS dev
               FROM telemetry t JOIN runs r ON r.run_id = t.run_id JOIN commands c ON c.decision_id = r.decision_id
               WHERE t.channel = 'flow_C_mL_min' GROUP BY t.run_id""",
        "Quarantine rate by injected fault (gold)":
            "SELECT injected_fault, count(*), avg(CASE WHEN status = 'quarantined' THEN 1 ELSE 0 END) FROM run_summary GROUP BY ALL",
        "One day of data (partition pruning)":
            "SELECT count(*), avg(value) FROM telemetry WHERE event_date = '2027-01-10'",
    }
    timings = {}
    for name, sql in queries.items():
        con.execute(sql).fetchall()  # warm
        reps = []
        for _ in range(5):
            t = time.perf_counter()
            con.execute(sql).fetchall()
            reps.append(time.perf_counter() - t)
        timings[name] = round(sorted(reps)[2] * 1000, 1)

    raw_bytes = None
    report = {
        "events": lines,
        "telemetry_rows": telemetry,
        "runs": con.execute("SELECT count(*) FROM runs").fetchone()[0],
        "campaigns": con.execute("SELECT count(DISTINCT campaign_id) FROM runs").fetchone()[0],
        "days_partitioned": len(list((lake / "silver" / "telemetry").iterdir())),
        "quarantined_records": con.execute("SELECT count(*) FROM quarantine").fetchone()[0] if (lake / "quarantine").exists() else 0,
        "ingest_seconds": round(ingest_s, 1),
        "ingest_events_per_second": round(lines / ingest_s),
        "gold_build_seconds": round(gold_s, 2),
        "gold_rows": gold,
        "source_gz_mb": round(log.stat().st_size / 1e6, 1),
        "bronze_mb": round(dir_bytes(lake / "bronze") / 1e6, 1),
        "silver_mb": round(dir_bytes(lake / "silver") / 1e6, 1),
        "gold_mb": round(dir_bytes(lake / "gold") / 1e6, 2),
        "query_median_ms": timings,
        "machine": "2 vCPU cloud container, single process",
    }
    (ROOT / "results").mkdir(exist_ok=True)
    (ROOT / "results" / "scale_report.json").write_text(json.dumps(report, indent=2))
    md = [
        "# Lakehouse scale test", "",
        f"{report['events']:,} events ({report['telemetry_rows']:,} telemetry readings, {report['runs']:,} runs, "
        f"{report['campaigns']} campaigns over {report['days_partitioned']} days), on a {report['machine']}.", "",
        "| Step | Result |", "|---|---|",
        f"| Ingest (validate, bronze + silver Parquet, checkpoint) | {report['ingest_seconds']} s, {report['ingest_events_per_second']:,} events/s |",
        f"| Build gold tables | {report['gold_build_seconds']} s |",
        f"| Source log (gzip JSON Lines) | {report['source_gz_mb']} MB |",
        f"| Silver (typed Parquet, zstd) | {report['silver_mb']} MB |",
        f"| Bronze (raw replay copy) | {report['bronze_mb']} MB |", "",
        "| Query (DuckDB over Parquet) | Median of 5 |", "|---|---|",
        *[f"| {k} | {v} ms |" for k, v in timings.items()], "",
    ]
    (ROOT / "results" / "scale_report.md").write_text("\n".join(md))
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main(*sys.argv[1:3])
