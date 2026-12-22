"""The whole distributed pipeline: API -> broker -> planner / rig / gate -> broker -> lake -> API.

Needs a broker:  npm run broker:up && KAFKA_BOOTSTRAP=localhost:19092 pytest api/tests/test_stack.py
Each test runs its own stack (separate topic prefix, lake and artifact store) and
compares the result with the single-process pipeline run on the same seed.
"""
import sys as _sys
from pathlib import Path as _Path

ROOT = _Path(__file__).resolve().parents[2]
for _p in (ROOT / "api", ROOT / "lakehouse"):
    if str(_p) not in _sys.path:
        _sys.path.insert(0, str(_p))

import json
import os
import socket
import subprocess
import sys
import time
import uuid

import pytest

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP")
pytestmark = pytest.mark.skipif(not BOOTSTRAP, reason="set KAFKA_BOOTSTRAP to run against a broker")

httpx = pytest.importorskip("httpx")

sys.path.insert(0, str(ROOT / "scripts"))
sys.path.insert(0, str(ROOT / "lakehouse" / "tests"))
from run_stack import Stack  # noqa: E402

import importlib.util  # noqa: E402

_spec = importlib.util.spec_from_file_location("lake_conftest", ROOT / "lakehouse" / "tests" / "conftest.py")
lake_conftest = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(lake_conftest)


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def reference(seed, decisions, optimizer, out):
    subprocess.run(["node", str(ROOT / "scripts" / "reference_run.mjs"), str(seed), str(decisions), "0.3", optimizer, str(out)],
                   check=True, capture_output=True)


@pytest.fixture
def stack(tmp_path):
    s = Stack(prefix=f"st{uuid.uuid4().hex[:6]}.", data=tmp_path / "stack", port=free_port(), bootstrap=BOOTSTRAP)
    s.start_all()
    s.http = httpx.Client(base_url=f"http://127.0.0.1:{s.port}", timeout=10)
    for _ in range(100):
        try:
            if s.http.get("/health").status_code == 200:
                break
        except httpx.TransportError:
            time.sleep(0.2)
    yield s
    s.stop()
    lake_conftest.delete_topics(BOOTSTRAP, s.prefix)


def wait_done(s, cid, runs, timeout=120, during=None):
    t0 = time.time()
    while time.time() - t0 < timeout:
        v = s.http.get(f"/campaigns/{cid}").json() if s.http.get(f"/campaigns/{cid}").status_code == 200 else {}
        if during:
            during(v)
        if v.get("status") == "completed" and v.get("runs_total") == runs:
            return v, time.time() - t0
        time.sleep(0.3)
    raise AssertionError(f"campaign {cid} did not finish: {v}")


def no_duplicates(lake):
    from labtwin_lake.query import connect
    con = connect(lake)
    for view in ["telemetry", "decisions", "commands", "runs", "measurements", "quality", "instruments", "steady"]:
        raw = con.execute(f"SELECT count(*) FROM read_parquet('{lake}/silver/{view}/**/*.parquet', hive_partitioning=1)").fetchone()[0]
        assert raw == con.execute(f"SELECT count(*) FROM {view}").fetchone()[0], view


def test_campaign_started_through_the_api_matches_the_single_process_pipeline(stack, tmp_path):
    r = stack.http.post("/campaigns", json={"seed": 7, "decisions": 10, "fault_rate": 0.3, "optimizer": "twin"})
    assert r.status_code == 202
    v, seconds = wait_done(stack, "lt-7-cb67afc3", runs=12)
    print(f"\n10-decision campaign through the distributed stack: {seconds:.1f} s")
    reference(7, 10, "twin", tmp_path / "ref.sqlite")
    lake_conftest.assert_gold_matches(stack.data / "lake", tmp_path / "ref.sqlite")
    no_duplicates(stack.data / "lake")
    assert stack.http.post("/campaigns", json={"seed": 7}).status_code == 409
    lin = stack.http.get(f"/runs/{v['runs'][0]['run_id']}/lineage").json()
    for f in lin["raw_files"].values():                        # the gate's artifact store, served and verified
        assert stack.http.get(f["url"]).status_code == 200
    # FAIR: the run as an ORD-style record, a versioned feature table, and the ML loop pinned to it
    rec = stack.http.get(f"/runs/{v['runs'][0]['run_id']}/ord").json()
    assert rec["outcomes"][0]["analyses"]["ir"]["data"]["media_type"] == "chemical/x-jcamp-dx"
    m = stack.http.post("/datasets/features/versions").json()
    assert m["created"] and m["rows"] == v["accepted"] and m["provenance"]["lake_position"]
    out = tmp_path / "card.json"
    subprocess.run([sys.executable, str(ROOT / "scripts" / "train_from_dataset.py"), "--api", str(stack.http.base_url).rstrip("/"),
                    "--out", str(out)], check=True, capture_output=True)
    assert json.loads(out.read_text())["trained_on"]["content_sha256"] == m["content_sha256"]


def test_every_part_can_crash_mid_campaign_without_changing_the_result(stack, tmp_path):
    assert stack.http.post("/campaigns", json={"seed": 9, "decisions": 12, "optimizer": "hybrid"}).status_code == 202
    victims = ["planner", "scheduler", "gate", "rig", "lake"]
    killed = []

    def chaos(v):
        # once the campaign has made progress, SIGKILL the next part and start it again
        if victims and v.get("runs_total", 0) >= 2 + 2 * len(killed):  # kills at 2, 4, 6, 8 and 10 runs
            name = victims.pop(0)
            stack.kill(name)
            stack.restart(name)
            killed.append(name)

    wait_done(stack, "lt-9-cb67afc3", runs=14, timeout=180, during=chaos)
    assert killed == ["planner", "scheduler", "gate", "rig", "lake"]
    reference(9, 12, "hybrid", tmp_path / "ref.sqlite")
    lake_conftest.assert_gold_matches(stack.data / "lake", tmp_path / "ref.sqlite", expected_runs=14)
    no_duplicates(stack.data / "lake")
    from labtwin_lake.lifecycle import check_lake
    from labtwin_lake.query import connect
    assert check_lake(connect(stack.data / "lake")) == {}       # every history legal and finished, despite the crashes


def test_a_manual_job_runs_once_and_matches_the_single_process_pipeline(stack, tmp_path):
    import sqlite3
    cond = {"T": 80, "tau": 12, "ratio": 3, "cat": 2}
    r = stack.http.post("/jobs", json={"conditions": cond, "plant_seed": 5}, headers={"X-Tenant": "lab-a"})
    assert r.status_code == 202
    cid = r.json()["campaign_id"]
    t0 = time.time()
    while True:
        v = stack.http.get(f"/campaigns/{cid}", headers={"X-Tenant": "lab-a"})
        if v.status_code == 200 and v.json()["status"] == "completed" and v.json()["runs_total"] >= 1:
            v = v.json()
            break
        assert time.time() - t0 < 60
        time.sleep(0.3)
    subprocess.run(["node", str(ROOT / "scripts" / "reference_run.mjs"), "manual", json.dumps(cond), "5", str(tmp_path / "ref.sqlite")],
                   check=True, capture_output=True)
    ref = sqlite3.connect(tmp_path / "ref.sqlite").execute("""
        SELECT r.status, m.conv_gc, m.etcl_ratio,
               (SELECT hash FROM run_artifacts WHERE run_id = r.id AND kind = 'gc_peak_table'),
               (SELECT count(*) FROM telemetry WHERE run_id = r.id)
        FROM runs r JOIN measurements m ON m.run_id = r.id ORDER BY r.id""").fetchall()
    got = [(x["status"], x["conv_gc"], x["etcl_ratio"]) for x in v["runs"]]
    assert got == [row[:3] for row in ref]
    run = stack.http.get(f"/runs/{v['runs'][0]['run_id']}", headers={"X-Tenant": "lab-a"}).json()
    assert (run["peaks_sha256"], run["telemetry_readings"]) == ref[0][3:]
    assert run["optimizer"] == "manual" and run["T_C"] == 80


def test_the_rig_interlock_refuses_a_forged_unsafe_command(stack):
    """Bypass the API and the planner: write an unsafe command straight onto the rig's queue."""
    from confluent_kafka import Producer
    run_id = "forged-d001-a1"
    env = {"topic": "lab.run_request", "key": run_id, "offset": 1, "event_time": "2027-01-04T09:00:00Z", "produced_at_ms": time.time() * 1000,
           "payload": {"campaign_id": "forged", "seed": 1, "epoch_ms": 0, "decision_id": "forged-d001", "command_id": "forged-d001-cmd",
                       "run_id": run_id, "attempt": 1, "conditions": {"T": 160, "tau": 10, "ratio": 2, "cat": 2}, "fault": None}}
    p = Producer({"bootstrap.servers": BOOTSTRAP})
    p.produce(stack.prefix + "lab.run_request", key=run_id.encode(), value=json.dumps(env).encode())
    p.flush(10)
    from labtwin_lake.query import connect
    t0 = time.time()
    while time.time() - t0 < 30:
        if (stack.data / "lake" / "silver" / "runs").exists():
            con = connect(stack.data / "lake")
            row = con.execute("SELECT status, detail FROM runs WHERE run_id = ?", [run_id]).fetchone()
            if row:
                assert row[0] == "rejected" and "BOILING" in row[1] and "T_RANGE" in row[1]
                tel = con.execute("SELECT count(*) FROM telemetry WHERE run_id = ?", [run_id]).fetchone()[0] if (stack.data / "lake" / "silver" / "telemetry").exists() else 0
                assert tel == 0                                  # the pumps never started
                return
        time.sleep(0.3)
    raise AssertionError("no verdict from the rig")


def test_tenants_share_the_single_rig_fairly_and_runs_never_overlap(stack, tmp_path):
    import sqlite3
    from labtwin_lake.lifecycle import check_lake
    from labtwin_lake.query import connect
    a, b = {"X-Tenant": "lab-a"}, {"X-Tenant": "lab-b"}
    # tenant A queues two campaigns at once, tenant B one campaign and a single job
    for seed, hdr in ((21, a), (22, a), (23, b)):
        assert stack.http.post("/campaigns", json={"seed": seed, "decisions": 4, "fault_rate": 0.3}, headers=hdr).status_code == 202
    job = stack.http.post("/jobs", json={"conditions": {"T": 90, "tau": 8, "ratio": 2.5, "cat": 1.5}}, headers=b).json()["campaign_id"]
    for cid, hdr in (("lt-21-cb67afc3", a), ("lt-22-cb67afc3", a), ("lt-23-cb67afc3", b), (job, b)):
        t0 = time.time()
        while stack.http.get(f"/campaigns/{cid}", headers=hdr).json().get("status") != "completed":
            assert time.time() - t0 < 120, cid
            time.sleep(0.3)
    time.sleep(1.0)
    con = connect(stack.data / "lake", live_gold=True)
    assert check_lake(con) == {}
    lc = con.execute("""SELECT run_id, tenant, requested_ms, scheduled_ms, running_ms, measured_ms, dispatch_seq
                        FROM run_lifecycle WHERE final_state <> 'rejected' ORDER BY dispatch_seq""").fetchall()
    # one physical rig: run intervals never overlap
    for prev, nxt in zip(lc, lc[1:]):
        assert prev[5] <= nxt[4], (prev[0], nxt[0])
    # round robin: a tenant is never served twice in a row while the other tenant's run was already waiting
    for i in range(1, len(lc)):
        if lc[i][1] == lc[i - 1][1]:
            other_waiting = [r for r in lc if r[1] != lc[i][1] and r[2] < lc[i - 1][3] and r[3] > lc[i][3]]
            assert not other_waiting, (lc[i - 1][0], lc[i][0], other_waiting)
    # sharing the rig doesn't change anyone's science
    for seed in (21, 22, 23):
        subprocess.run(["node", str(ROOT / "scripts" / "reference_run.mjs"), str(seed), "4", "0.3", "twin", str(tmp_path / f"r{seed}.sqlite")],
                       check=True, capture_output=True)
        ref = sqlite3.connect(tmp_path / f"r{seed}.sqlite").execute(
            "SELECT r.id, r.status, m.conv_gc FROM runs r JOIN measurements m ON m.run_id = r.id ORDER BY r.id").fetchall()
        got = con.execute("SELECT run_id, status, conv_gc FROM run_summary WHERE campaign_id = ? ORDER BY run_id", [f"lt-{seed}-cb67afc3"]).fetchall()
        assert [tuple(x) for x in got] == ref
    # the hardware log shows the valve sequence of a real sampling cycle
    run = lc[0][0]
    hdr = a if lc[0][1] == "lab-a" else b
    log = stack.http.get(f"/runs/{run}/lineage", headers=hdr).json()["device_log"]
    seq = [(d["device"], d["state"]) for d in log if d["device"] in ("sample_valve", "diverter_valve")]
    assert seq == [("diverter_valve", "waste"), ("sample_valve", "load"), ("diverter_valve", "collect"),
                   ("sample_valve", "inject"), ("sample_valve", "load"), ("diverter_valve", "waste")]
    # high-frequency spectra and the asynchronous chromatogram arrived and were aligned
    lin = stack.http.get(f"/runs/{run}/lineage", headers=hdr).json()
    assert lin["streams"]["ftir_spectra"] == 4 * (lin["telemetry_readings"] // 6 - 1) and lin["streams"]["chromatogram"]["trace_points"] > 100
    sp = stack.http.get(f"/runs/{run}/spectra?every=10", headers=hdr).json()
    assert len(sp["axis_cm1"]) == 126 and all(len(f["absorbance"]) == 126 for f in sp["frames"])
    ingest = {c["id"]: c for c in lin["quality"]["checks"] if c["id"] in ("spectra_complete", "ir_cell_signal", "gc_timing", "ir_gc_aligned")}
    assert len(ingest) == 4 and abs(ingest["gc_timing"]["alignment"]["gc_clock_skew_s"]) < 2
    clean = con.execute("""SELECT count(*) FROM quality q JOIN runs r ON r.run_id = q.key
                           WHERE r.injected_fault IS NULL AND r.status <> 'rejected'""").fetchone()[0]
    flagged = con.execute("""SELECT q.key, q.failed_checks FROM quality q JOIN runs r ON r.run_id = q.key
                             WHERE r.injected_fault IS NULL AND regexp_matches(q.failed_checks, 'spectra_complete|ir_cell_signal|gc_timing|ir_gc_aligned')""").fetchall()
    assert clean > 5 and flagged == []              # no ingestion false alarms on clean runs
    hist = stack.http.get(f"/runs/{run}/history", headers=hdr).json()
    assert hist["legal"] and [t["to"] for t in hist["transitions"]][:4] == ["requested", "scheduled", "running", "measured"]
