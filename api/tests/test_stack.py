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


def test_every_part_can_crash_mid_campaign_without_changing_the_result(stack, tmp_path):
    assert stack.http.post("/campaigns", json={"seed": 9, "decisions": 12, "optimizer": "hybrid"}).status_code == 202
    victims = ["planner", "gate", "rig", "lake"]
    killed = []

    def chaos(v):
        # once the campaign has made progress, SIGKILL the next part and start it again
        if victims and v.get("runs_total", 0) >= 2 + 2 * len(killed):
            name = victims.pop(0)
            stack.kill(name)
            stack.restart(name)
            killed.append(name)

    wait_done(stack, "lt-9-cb67afc3", runs=14, timeout=180, during=chaos)
    assert killed == ["planner", "gate", "rig", "lake"]
    reference(9, 12, "hybrid", tmp_path / "ref.sqlite")
    lake_conftest.assert_gold_matches(stack.data / "lake", tmp_path / "ref.sqlite", expected_runs=14)
    no_duplicates(stack.data / "lake")
