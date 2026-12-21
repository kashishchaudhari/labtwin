"""Guarantees of the lakehouse, tested against the committed sample campaign
(results/events.jsonl.gz and the provenance database written by the same run)."""
import gzip
import json
import sqlite3

import pytest

from conftest import SAMPLE_DB, SAMPLE_LOG
from labtwin_lake.consumer import Consumer
from labtwin_lake.query import build_gold, connect


def sample_lines():
    with gzip.open(SAMPLE_LOG, "rt") as f:
        return [l.rstrip("\n") for l in f]


def build(tmp_path, lines, name="lake", batch=1000, **kw):
    log = tmp_path / f"{name}.jsonl"
    log.write_text("\n".join(lines) + "\n")
    lake = tmp_path / name
    Consumer(lake).consume(log, batch_lines=batch, **kw)
    return lake, log


def counts(lake):
    con = connect(lake)
    return {t: con.execute(f"SELECT count(*) FROM {t}").fetchone()[0]
            for t in ["telemetry", "decisions", "commands", "runs", "measurements", "quality", "instruments", "steady"]}


def test_every_record_is_accounted_for(tmp_path):
    lines = sample_lines()
    lake, _ = build(tmp_path, lines)
    st = json.loads((lake / "_state" / "checkpoint.json").read_text())
    assert st["lines"] == len(lines)
    topics = {k.split(":")[0] for k in st["accounting"]}
    for t in topics:
        a = st["accounting"]
        assert a.get(f"{t}:in", 0) == a.get(f"{t}:silver", 0) + a.get(f"{t}:quarantined", 0)
    bronze = sum(len(gzip.decompress(p.read_bytes()).decode().splitlines()) for p in (lake / "bronze" / "events").glob("*.gz"))
    assert bronze == len(lines)


def test_contract_violations_are_quarantined_with_a_reason(tmp_path):
    good = json.loads(next(l for l in sample_lines() if '"rig.telemetry"' in l))
    decision = json.loads(next(l for l in sample_lines() if '"lab.decision"' in l))

    def tel(**payload):
        r = json.loads(json.dumps(good))
        r["payload"].update(payload)
        r["payload"]["seq"] = 10_000 + len(payload)  # distinct natural key
        return json.dumps(r)

    bad_decision = json.loads(json.dumps(decision))
    del bad_decision["payload"]["optimizer"]
    lines = [
        json.dumps(good),
        tel(value=999.0),                       # out of contract range
        tel(value="hot"),                       # not a number
        tel(channel="mystery_sensor"),          # unknown channel
        '{"topic": "rig.telemetry", "truncated',  # unparseable
        json.dumps({**good, "topic": "rig.camera"}),  # unknown topic
        json.dumps(bad_decision),               # breaks the JSON Schema
    ]
    lake, _ = build(tmp_path, lines)
    con = connect(lake)
    assert con.execute("SELECT count(*) FROM telemetry").fetchone()[0] == 1
    reasons = [r[0] for r in con.execute("SELECT reason FROM quarantine ORDER BY line_in_batch").fetchall()]
    assert len(reasons) == 6
    assert "outside contract range" in reasons[0]
    assert "not a finite number" in reasons[1]
    assert "unknown channel" in reasons[2]
    assert "unparseable JSON" in reasons[3]
    assert "unknown topic" in reasons[4]
    assert "optimizer" in reasons[5]


def test_crash_mid_run_then_restart_gives_no_duplicates_and_no_loss(tmp_path, monkeypatch):
    lines = sample_lines()
    clean, _ = build(tmp_path, lines, name="clean")

    log = tmp_path / "crash.jsonl"
    log.write_text("\n".join(lines) + "\n")
    lake = tmp_path / "crash"
    real_commit = Consumer.commit
    calls = {"n": 0}

    def flaky_commit(self, state):
        calls["n"] += 1
        if calls["n"] == 2:  # batch 2's files are written, its checkpoint is not
            raise RuntimeError("simulated crash")
        real_commit(self, state)

    monkeypatch.setattr(Consumer, "commit", flaky_commit)
    with pytest.raises(RuntimeError):
        Consumer(lake).consume(log, batch_lines=1000)
    monkeypatch.setattr(Consumer, "commit", real_commit)
    Consumer(lake).consume(log, batch_lines=1000)  # restart

    assert counts(lake) == counts(clean)
    raw = connect(lake).execute("SELECT count(*) - count(DISTINCT (run_id, seq)) FROM telemetry_raw").fetchone()[0]
    assert raw == 0  # batch 2 was rewritten in place, not appended


def test_replayed_events_are_deduplicated_on_read(tmp_path):
    lines = sample_lines()
    lake, _ = build(tmp_path, lines + lines[100:400])  # an at-least-once producer resends 300 lines
    con = connect(lake)
    assert con.execute("SELECT count(*) FROM telemetry_raw").fetchone()[0] > 3672
    assert counts(lake) == counts(build(tmp_path, lines, name="once")[0])


def test_resume_from_checkpoint_matches_single_pass(tmp_path):
    lines = sample_lines()
    log = tmp_path / "r.jsonl"
    log.write_text("\n".join(lines) + "\n")
    lake = tmp_path / "resumed"
    Consumer(lake).consume(log, batch_lines=700, max_batches=2)
    Consumer(lake).consume(log, batch_lines=700)
    assert counts(lake) == counts(build(tmp_path, lines, name="single")[0])


def test_follow_mode_waits_for_a_half_written_line(tmp_path):
    lines = sample_lines()[:50]
    log = tmp_path / "live.jsonl"
    log.write_text("\n".join(lines[:49]) + "\n" + lines[49][:40])  # producer mid-write
    lake = tmp_path / "live"
    Consumer(lake).consume(log, batch_lines=100)
    st = json.loads((lake / "_state" / "checkpoint.json").read_text())
    assert st["lines"] == 49
    with open(log, "a") as f:
        f.write(lines[49][40:] + "\n")  # producer finishes the line
    Consumer(lake).consume(log, batch_lines=100)
    st = json.loads((lake / "_state" / "checkpoint.json").read_text())
    assert st["lines"] == 50 and not (lake / "quarantine").exists()


def test_gold_matches_the_provenance_database_exactly(tmp_path):
    lake, _ = build(tmp_path, sample_lines())
    build_gold(lake)
    gold = {r[0]: r[1:] for r in connect(lake).execute(
        "SELECT run_id, status, conv_gc, etcl_ratio, ir_sha256, gc_sha256, peaks_sha256, telemetry_readings FROM run_summary").fetchall()}
    db = sqlite3.connect(SAMPLE_DB)
    rows = db.execute("""
        SELECT r.id, r.status, m.conv_gc, m.etcl_ratio,
               (SELECT hash FROM run_artifacts WHERE run_id = r.id AND kind = 'ir_spectrum'),
               (SELECT hash FROM run_artifacts WHERE run_id = r.id AND kind = 'gc_chromatogram'),
               (SELECT hash FROM run_artifacts WHERE run_id = r.id AND kind = 'gc_peak_table'),
               (SELECT count(*) FROM telemetry WHERE run_id = r.id)
        FROM runs r JOIN measurements m ON m.run_id = r.id""").fetchall()
    assert len(rows) == len(gold) == 12
    for run_id, status, conv, etcl, ir, gc, pk, n in rows:
        g = gold[run_id]
        assert g[0] == status
        assert g[1] == pytest.approx(conv, abs=1e-12)
        assert g[2] == pytest.approx(etcl, abs=1e-12)
        assert (g[3], g[4], g[5]) == (ir, gc, pk)  # lineage survives the trip into the lake
        assert g[6] == n


def test_gold_lineage_is_complete_and_checks_line_up(tmp_path):
    lake, _ = build(tmp_path, sample_lines())
    build_gold(lake)
    con = connect(lake)
    missing = con.execute("""SELECT count(*) FROM run_summary WHERE optimizer IS NULL OR q_a_ml_min IS NULL
                             OR ir_sha256 IS NULL OR conv_gc IS NULL OR calibration_id IS NULL""").fetchone()[0]
    assert missing == 0
    # quarantined runs are exactly the ones with a failed fail-level check
    bad = con.execute("""SELECT count(*) FROM run_summary
                         WHERE (status = 'quarantined') <> (coalesce(failed_fail_level, '') <> '')""").fetchone()[0]
    assert bad == 0


def test_telemetry_is_partitioned_by_day(tmp_path):
    lake, _ = build(tmp_path, sample_lines())
    parts = sorted(p.name for p in (lake / "silver" / "telemetry").iterdir())
    assert parts == ["event_date=2027-01-04"]
    assert connect(lake).execute("SELECT DISTINCT event_date FROM telemetry").fetchone()[0] is not None
