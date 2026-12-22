"""Time campaigns through the distributed stack (API -> broker -> services -> lake -> API)
against the single-process pipeline on the same seeds. Needs a broker (npm run broker:up).
Writes results/stack_report.json and results/stack_report.md.
"""
import json
import os
import subprocess
import sys
import tempfile
import time
import uuid
from pathlib import Path

import httpx

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
sys.path.insert(0, str(ROOT / "lakehouse" / "tests"))
from run_stack import Stack  # noqa: E402
from conftest import assert_gold_matches, delete_topics  # noqa: E402

BOOT = os.environ.get("KAFKA_BOOTSTRAP", "localhost:19092")
CASES = [(7, 10, "twin"), (9, 12, "hybrid"), (11, 20, "gp")]


def main():
    tmp = Path(tempfile.mkdtemp())
    s = Stack(prefix=f"bench{uuid.uuid4().hex[:6]}.", data=tmp / "stack", port=8123, bootstrap=BOOT)
    s.start_all()
    http = httpx.Client(base_url="http://127.0.0.1:8123", timeout=10)
    for _ in range(100):
        try:
            http.get("/health")
            break
        except httpx.TransportError:
            time.sleep(0.2)
    out = []
    try:
        for seed, decisions, opt in CASES:
            t0 = time.perf_counter()
            subprocess.run(["node", "scripts/reference_run.mjs", str(seed), str(decisions), "0.3", opt, str(tmp / f"ref{seed}.sqlite")],
                           cwd=ROOT, check=True, capture_output=True)
            mono = time.perf_counter() - t0
            cid = http.post("/campaigns", json={"seed": seed, "decisions": decisions, "optimizer": opt}).json()["campaign_id"]
            t0 = time.perf_counter()
            while True:
                v = http.get(f"/campaigns/{cid}").json()
                if v["status"] == "completed":
                    break
                time.sleep(0.1)
            dist = time.perf_counter() - t0
            out.append({"campaign_id": cid, "optimizer": opt, "decisions": decisions, "runs": v["runs_total"],
                        "single_process_s": round(mono, 1), "distributed_s": round(dist, 1),
                        "overhead_per_run_ms": round(1000 * (dist - mono) / v["runs_total"])})
        # all three campaigns are in one lake; compare each against its reference
        import sqlite3
        from labtwin_lake.query import connect
        con = connect(s.data / "lake", live_gold=True)
        for r, (seed, _, _) in zip(out, CASES):
            ref = sqlite3.connect(tmp / f"ref{seed}.sqlite").execute(
                "SELECT r.id, r.status, m.conv_gc FROM runs r JOIN measurements m ON m.run_id = r.id").fetchall()
            got = {x[0]: x[1:] for x in con.execute("SELECT run_id, status, conv_gc FROM run_summary WHERE campaign_id = ?", [r["campaign_id"]]).fetchall()}
            r["identical_to_single_process"] = len(ref) == len(got) and all(got[i] == (st, c) for i, st, c in ref)
    finally:
        s.stop()
        delete_topics(BOOT, s.prefix)
    report = {"machine": f"{os.cpu_count()} vCPU; broker, 3 services, lake consumer and API on one host", "campaigns": out}
    (ROOT / "results" / "stack_report.json").write_text(json.dumps(report, indent=2) + "\n")
    rows = "\n".join(f"| {r['campaign_id']} | {r['optimizer']} | {r['decisions']} / {r['runs']} | {r['single_process_s']} s | {r['distributed_s']} s | "
                     f"{r['overhead_per_run_ms']} ms | {'yes' if r['identical_to_single_process'] else 'NO'} |" for r in out)
    (ROOT / "results" / "stack_report.md").write_text(f"""# Distributed stack vs single process

{report['machine']}. Distributed time runs from the API accepting the request to the
lake showing the campaign completed (planner -> scheduler -> rig -> gate -> planner for every run,
each hop a Kafka transaction, plus the lake consumer and the API read). Single-process
time includes starting Node.

| Campaign | Optimizer | Decisions / runs | Single process | Distributed | Overhead per run | Same results |
|---|---|---|---|---|---|---|
{rows}
""")
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
