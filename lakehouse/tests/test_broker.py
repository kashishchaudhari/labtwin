"""The streaming path against a real Kafka-compatible broker (Redpanda).

Runs only when KAFKA_BOOTSTRAP is set, e.g. after `docker compose up -d --wait`:
    KAFKA_BOOTSTRAP=localhost:19092 pytest lakehouse/tests/test_broker.py
"""
import json
import os
import subprocess
import sys
import time
import uuid
from pathlib import Path

import numpy as np
import pytest

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP")
pytestmark = pytest.mark.skipif(not BOOTSTRAP, reason="set KAFKA_BOOTSTRAP to run against a broker")
pytest.importorskip("confluent_kafka")

from conftest import ROOT, assert_gold_matches, delete_topics  # noqa: E402
from labtwin_lake.consumer import Consumer  # noqa: E402
from labtwin_lake.kafka_source import KafkaSource  # noqa: E402
from labtwin_lake.query import connect  # noqa: E402

EXPECTED = {"rig.telemetry": 3672, "lab.decision": 10, "lab.command": 10, "rig.steady": 12,
            "rig.instrument": 12, "lab.quality": 12, "lab.measurement": 12, "lab.run": 12}


def produce(prefix, db, wait=True, decisions=10, pace=0):
    cmd = ["node", str(ROOT / "scripts" / "stream_to_broker.mjs"), "--bootstrap", BOOTSTRAP,
           "--prefix", prefix, "--db", str(db), "--decisions", str(decisions), "--pace", str(pace)]
    if not wait:
        return subprocess.Popen(cmd, cwd=ROOT, stdout=subprocess.PIPE, text=True)
    out = subprocess.run(cmd, cwd=ROOT, check=True, capture_output=True, text=True).stdout
    return json.loads(out.strip().splitlines()[-1])


@pytest.fixture(scope="module")
def campaign(tmp_path_factory):
    """One campaign published once; tests read it with their own lakes and consumer groups."""
    prefix = f"t{uuid.uuid4().hex[:8]}."
    db = tmp_path_factory.mktemp("broker") / "run.sqlite"
    summary = produce(prefix, db)
    assert summary["by_topic"] == EXPECTED
    yield prefix, db
    delete_topics(BOOTSTRAP, prefix)


def raw_and_dedup(lake):
    con = connect(lake)
    out = {}
    for view in ["telemetry", "decisions", "commands", "runs", "measurements", "quality", "instruments", "steady"]:
        raw = con.execute(f"SELECT count(*) FROM read_parquet('{lake}/silver/{view}/**/*.parquet', hive_partitioning=1)").fetchone()[0]
        out[view] = (raw, con.execute(f"SELECT count(*) FROM {view}").fetchone()[0])
    return out


def test_campaign_through_the_broker_matches_the_provenance_store(campaign, tmp_path):
    prefix, db = campaign
    src = KafkaSource(BOOTSTRAP, group=f"g-{uuid.uuid4().hex[:6]}", prefix=prefix)
    Consumer(tmp_path / "lake").consume(src, batch_lines=700)
    state = json.loads((tmp_path / "lake" / "_state" / "checkpoint.json").read_text())
    assert state["position"] == {k: v for k, v in src.end_offsets().items() if v}   # everything on the broker was consumed
    acc = state["accounting"]
    for topic, n in EXPECTED.items():
        assert acc[f"{topic}:in"] == n == acc[f"{topic}:silver"] + acc.get(f"{topic}:quarantined", 0)
    src.close()
    assert_gold_matches(tmp_path / "lake", db)


def test_telemetry_is_partitioned_by_run_and_stays_in_order(campaign, tmp_path):
    prefix, _ = campaign
    src = KafkaSource(BOOTSTRAP, group=f"g-{uuid.uuid4().hex[:6]}", prefix=prefix)
    Consumer(tmp_path / "lake").consume(src, batch_lines=5000)
    src.close()
    con = connect(tmp_path / "lake")
    # every run's readings arrive in the order they were produced
    disorder = con.execute("""SELECT count(*) FROM (
        SELECT topic_offset - lag(topic_offset) OVER (PARTITION BY run_id ORDER BY batch, seq) AS d FROM telemetry) WHERE d < 0""").fetchone()[0]
    assert disorder == 0
    pos = json.loads((tmp_path / "lake" / "_state" / "checkpoint.json").read_text())["position"]
    assert sum(1 for k, v in pos.items() if ".rig.telemetry:" in k and v > 0) == 3   # all three partitions used


def test_crash_before_commit_loses_nothing_and_duplicates_nothing(campaign, tmp_path):
    prefix, db = campaign
    lake, group = tmp_path / "lake", f"g-{uuid.uuid4().hex[:6]}"
    code = (f"import sys; sys.path.insert(0, {str(ROOT / 'lakehouse')!r});"
            "from labtwin_lake.consumer import Consumer; from labtwin_lake.kafka_source import KafkaSource;"
            f"Consumer({str(lake)!r}).consume(KafkaSource({BOOTSTRAP!r}, group={group!r}, prefix={prefix!r}), batch_lines=500)")
    r = subprocess.run([sys.executable, "-c", code], env={**os.environ, "LABTWIN_CRASH_BEFORE_COMMIT": "3"})
    assert r.returncode == 17                                   # died with batch 3 written but not committed
    assert json.loads((lake / "_state" / "checkpoint.json").read_text())["batches"] == 2
    src = KafkaSource(BOOTSTRAP, group=group, prefix=prefix)
    Consumer(lake).consume(src, batch_lines=500)               # restart from the lake's checkpoint
    src.close()
    counts = raw_and_dedup(lake)
    assert counts["telemetry"] == (3672, 3672)                 # raw files hold no duplicates either
    assert all(raw == dedup for raw, dedup in counts.values())
    assert_gold_matches(lake, db)


def test_a_fresh_lake_replays_the_topic_to_the_same_gold(campaign, tmp_path):
    prefix, db = campaign
    for name in ("a", "b"):
        src = KafkaSource(BOOTSTRAP, group=f"g-{uuid.uuid4().hex[:6]}", prefix=prefix)
        Consumer(tmp_path / name).consume(src, batch_lines=900 if name == "a" else 2000)
        src.close()
        assert_gold_matches(tmp_path / name, db)


def test_streaming_latency_while_the_campaign_runs(tmp_path):
    """Paced like a real rig; every event must be queryable in the lake soon after it is emitted."""
    prefix = f"live{uuid.uuid4().hex[:6]}."
    proc = produce(prefix, tmp_path / "run.sqlite", wait=False, pace=30)
    src = KafkaSource(BOOTSTRAP, group="live", prefix=prefix, poll_s=0.05)
    deadline = time.time() + 30
    while True:                                                # wait for the producer to create its topics
        try:
            src.end_offsets()
            break
        except Exception:
            assert time.time() < deadline
            src.close()
            time.sleep(0.2)
    e2e, consume_leg = [], []

    def on_batch(st):
        for b, p in zip(st.broker_ts, st.produced_ms):
            e2e.append(st.committed_at * 1000 - p)
            consume_leg.append(st.committed_at * 1000 - b)

    Consumer(tmp_path / "lake").consume(src, batch_lines=2000, follow=True, poll_s=0.02, idle_exit_s=4, on_batch=on_batch)
    proc.wait(timeout=60)
    src.close()
    delete_topics(BOOTSTRAP, prefix)
    assert len(e2e) == sum(EXPECTED.values())
    p95_consume, p95_e2e = np.percentile(consume_leg, 95), np.percentile(e2e, 95)
    print(f"\nbroker -> lake p95 {p95_consume:.0f} ms; produced -> lake p95 {p95_e2e:.0f} ms")
    assert p95_consume < 1000   # generous for shared CI runners; about 0.3 s locally
    assert p95_e2e < 1000
    assert_gold_matches(tmp_path / "lake", tmp_path / "run.sqlite")
