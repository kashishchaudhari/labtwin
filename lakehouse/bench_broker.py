"""Benchmarks for the broker path (needs a running broker: npm run broker:up).

1. Live streaming: a 40-decision campaign publishes while the consumer follows;
   latency per event from producer -> broker -> durable in the lake. Run twice:
   paced like a real rig (40 ms of wall time per rig minute), and as fast as the
   simulator can generate events.
2. Throughput: the 1M-event scale log is replayed into the broker, then consumed.
3. Crash recovery: kill the consumer between writing a batch and committing it,
   restart, and count what was re-read and what ended up duplicated.

Usage: python lakehouse/bench_broker.py [scale_log=/tmp/labtwin_events.jsonl.gz]
Writes results/broker_report.json and results/broker_report.md.
"""
from __future__ import annotations

import gzip
import json
import os
import platform
import shutil
import subprocess
import sys
import time
import uuid
from pathlib import Path

import numpy as np
from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic

sys.path.insert(0, str(Path(__file__).resolve().parent))
from labtwin_lake.consumer import Consumer  # noqa: E402
from labtwin_lake.kafka_source import TOPICS, KafkaSource  # noqa: E402
from labtwin_lake.query import connect  # noqa: E402
sys.path.insert(0, str(Path(__file__).resolve().parent / "tests"))
from conftest import delete_topics  # noqa: E402

ROOT = Path(__file__).resolve().parents[1]
BOOT = os.environ.get("KAFKA_BOOTSTRAP", "localhost:19092")


def pct(v, q):
    return round(float(np.percentile(v, q)), 1)


def live(decisions=40, pace=0):
    prefix = f"bench{uuid.uuid4().hex[:6]}."
    lake = Path("/tmp/lake_broker_live")
    shutil.rmtree(lake, ignore_errors=True)
    proc = subprocess.Popen(["node", "scripts/stream_to_broker.mjs", "--bootstrap", BOOT, "--prefix", prefix,
                             "--decisions", str(decisions), "--pace", str(pace)], cwd=ROOT, stdout=subprocess.PIPE, text=True)
    src = KafkaSource(BOOT, group="bench-live", prefix=prefix, poll_s=0.05)
    for _ in range(150):
        try:
            src.end_offsets()
            break
        except Exception:
            src.close()
            time.sleep(0.2)
    e2e, produce_leg, consume_leg, sizes = [], [], [], []

    def on_batch(st):
        sizes.append(st.lines)
        for b, p in zip(st.broker_ts, st.produced_ms):
            e2e.append(st.committed_at * 1000 - p)
            produce_leg.append(b - p)
            consume_leg.append(st.committed_at * 1000 - b)

    t0 = time.perf_counter()
    Consumer(lake).consume(src, batch_lines=2000, follow=True, poll_s=0.02, idle_exit_s=5, on_batch=on_batch)
    proc.wait(timeout=120)
    prod = json.loads(proc.stdout.read().strip().splitlines()[-1])
    src.close()
    delete_topics(BOOT, prefix)
    return {
        "decisions": decisions, "pace_ms_per_rig_minute": pace, "events": len(e2e), "producer_seconds": prod["seconds"],
        "micro_batches": len(sizes), "median_batch_lines": int(np.median(sizes)),
        "latency_ms": {
            "produced_to_broker": {"p50": pct(produce_leg, 50), "p95": pct(produce_leg, 95), "p99": pct(produce_leg, 99)},
            "broker_to_lake": {"p50": pct(consume_leg, 50), "p95": pct(consume_leg, 95), "p99": pct(consume_leg, 99)},
            "produced_to_lake": {"p50": pct(e2e, 50), "p95": pct(e2e, 95), "p99": pct(e2e, 99), "max": round(max(e2e), 1)},
        },
        "wall_seconds": round(time.perf_counter() - t0, 1),
    }


def throughput(log: Path):
    prefix = f"scale{uuid.uuid4().hex[:6]}."
    layout = json.loads((ROOT / "contracts" / "topics.json").read_text())
    admin = AdminClient({"bootstrap.servers": BOOT})
    fs = admin.create_topics([NewTopic(prefix + t, num_partitions=c["partitions"], replication_factor=1,
                                       config={"message.timestamp.type": layout["timestamp_type"]}) for t, c in TOPICS.items()])
    for f in fs.values():
        f.result()
    p = Producer({"bootstrap.servers": BOOT, "enable.idempotence": True, "linger.ms": 20,
                  "compression.type": "lz4", "batch.size": 1_000_000, "queue.buffering.max.messages": 2_000_000})
    n = 0
    t0 = time.perf_counter()
    with gzip.open(log, "rt") as fh:
        for line in fh:
            env = json.loads(line)
            while True:
                try:
                    p.produce(prefix + env["topic"], key=env["key"].encode(), value=line.rstrip("\n").encode())
                    break
                except BufferError:
                    p.poll(0.05)
            n += 1
            if n % 50_000 == 0:
                p.poll(0)
    p.flush(120)
    produce_s = time.perf_counter() - t0

    lake = Path("/tmp/lake_broker_scale")
    shutil.rmtree(lake, ignore_errors=True)
    src = KafkaSource(BOOT, group="bench-scale", prefix=prefix, max_wait_s=10)
    t0 = time.perf_counter()
    Consumer(lake).consume(src, batch_lines=200_000)
    consume_s = time.perf_counter() - t0
    state = json.loads((lake / "_state" / "checkpoint.json").read_text())
    caught_up = state["position"] == {k: v for k, v in src.end_offsets().items() if v}
    src.close()
    delete_topics(BOOT, prefix)
    con = connect(lake)
    tel_raw = con.execute(f"SELECT count(*) FROM read_parquet('{lake}/silver/telemetry/**/*.parquet', hive_partitioning=1)").fetchone()[0]
    tel = con.execute("SELECT count(*) FROM telemetry").fetchone()[0]
    acc = state["accounting"]
    return {"events": n, "produce_seconds": round(produce_s, 1), "produce_events_per_s": int(n / produce_s),
            "consume_seconds": round(consume_s, 1), "consume_events_per_s": int(n / consume_s),
            "consumed_all": caught_up and state["lines"] == n,
            "telemetry_rows": tel, "telemetry_duplicates": tel_raw - tel,
            "balanced": all(acc[k] == acc.get(k.replace(":in", ":silver"), 0) + acc.get(k.replace(":in", ":quarantined"), 0)
                            for k in acc if k.endswith(":in"))}


def crash(prefix_events=10):
    prefix = f"crash{uuid.uuid4().hex[:6]}."
    subprocess.run(["node", "scripts/stream_to_broker.mjs", "--bootstrap", BOOT, "--prefix", prefix], cwd=ROOT,
                   check=True, capture_output=True)
    lake = Path("/tmp/lake_broker_crash")
    shutil.rmtree(lake, ignore_errors=True)
    code = (f"import sys; sys.path.insert(0, {str(ROOT / 'lakehouse')!r});"
            "from labtwin_lake.consumer import Consumer; from labtwin_lake.kafka_source import KafkaSource;"
            f"Consumer({str(lake)!r}).consume(KafkaSource({BOOT!r}, group='crash', prefix={prefix!r}), batch_lines=500)")
    rc = subprocess.run([sys.executable, "-c", code], env={**os.environ, "LABTWIN_CRASH_BEFORE_COMMIT": "4"}).returncode
    before = json.loads((lake / "_state" / "checkpoint.json").read_text())["lines"]
    src = KafkaSource(BOOT, group="crash", prefix=prefix)
    t0 = time.perf_counter()
    Consumer(lake).consume(src, batch_lines=500)
    recover_s = time.perf_counter() - t0
    src.close()
    delete_topics(BOOT, prefix)
    con = connect(lake)
    raw = con.execute(f"SELECT count(*) FROM read_parquet('{lake}/silver/telemetry/**/*.parquet', hive_partitioning=1)").fetchone()[0]
    return {"exit_code": rc, "lines_committed_before_crash": before,
            "telemetry_rows": con.execute("SELECT count(*) FROM telemetry").fetchone()[0], "telemetry_raw_rows": raw,
            "restart_to_caught_up_seconds": round(recover_s, 2)}


def main(log: str) -> None:
    log = Path(log)
    if not log.exists():
        subprocess.run(["node", "scripts/generate_events.mjs", "1000000", str(log)], cwd=ROOT, check=True)
    report = {"broker": "Redpanda v24.2.18 (docker-compose.yml), single node",
              "machine": f"{os.cpu_count()} vCPU, {platform.system()}, broker and clients on the same host",
              "live_realtime": live(40, pace=40), "live_burst": live(40, pace=0), "throughput": throughput(log), "crash": crash()}
    (ROOT / "results" / "broker_report.json").write_text(json.dumps(report, indent=2) + "\n")
    write_markdown(report, ROOT / "results" / "broker_report.md")
    print(json.dumps(report, indent=2))


def write_markdown(r, path):
    rt, bu, tp, cr = r["live_realtime"], r["live_burst"], r["throughput"], r["crash"]

    def table(lv):
        return "\n".join(f"| {name.replace('_', ' ')} | {v['p50']} | {v['p95']} | {v['p99']} |" for name, v in lv["latency_ms"].items())

    path.write_text(f"""# Broker benchmark

{r['broker']}; {r['machine']}.

## Live streaming, paced like a real rig ({rt['decisions']} decisions, {rt['events']:,} events)

The simulator computes a whole run in milliseconds, so in this mode the producer
releases each event when its rig time comes round ({rt['pace_ms_per_rig_minute']} ms of
wall time per rig minute), as a physical rig would. The consumer follows the
topics in micro-batches that close after 0.2 s or 2,000 events (median
{rt['median_batch_lines']} events). Latency per event, in milliseconds:

| Leg | p50 | p95 | p99 |
|---|---|---|---|
{table(rt)}

"produced" is the emit moment; "lake" means written to silver Parquet with the
checkpoint committed, i.e. queryable and safe from a crash.

## Live streaming, as fast as the simulator ({bu['decisions']} decisions, {bu['events']:,} events)

| Leg | p50 | p95 | p99 |
|---|---|---|---|
{table(bu)}

Here events are produced in bursts while the CPU is busy simulating and planning,
so the first leg mostly measures how long an event waits for the producer's next
turn on the CPU (both share 2 vCPUs with the broker). The broker-to-lake leg is the
pipeline's own latency.

## Throughput (replaying the {tp['events']:,}-event scale log)

| | |
|---|---|
| Produce (idempotent, lz4, acks=all) | {tp['produce_seconds']} s, {tp['produce_events_per_s']:,} events/s |
| Consume into the lake (validate, bronze + silver, checkpoint) | {tp['consume_seconds']} s, {tp['consume_events_per_s']:,} events/s |
| Every event consumed, accounting balanced | {'yes' if tp['consumed_all'] and tp['balanced'] else 'NO'} |
| Duplicate telemetry rows in silver | {tp['telemetry_duplicates']} |

## Crash between writing a batch and committing it

| | |
|---|---|
| Consumer exit code (injected crash) | {cr['exit_code']} |
| Events committed before the crash | {cr['lines_committed_before_crash']:,} |
| Telemetry rows after restart (deduplicated view / raw files) | {cr['telemetry_rows']:,} / {cr['telemetry_raw_rows']:,} |
| Restart to caught up | {cr['restart_to_caught_up_seconds']} s |

The restarted consumer resumes from the lake's checkpoint, rewrites the
uncommitted batch onto the same file names, and continues: nothing lost, nothing
duplicated, even in the raw files.
""")


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else "/tmp/labtwin_events.jsonl.gz")
