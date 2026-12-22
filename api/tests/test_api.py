"""API against a lake built from the committed sample campaign (no broker needed)."""
import sys as _sys
from pathlib import Path as _Path

ROOT = _Path(__file__).resolve().parents[2]
for _p in (ROOT / "api", ROOT / "lakehouse"):
    if str(_p) not in _sys.path:
        _sys.path.insert(0, str(_p))

import hashlib
import json
import sqlite3
import subprocess
import sys

import pytest
from fastapi.testclient import TestClient

from labtwin_api.app import Settings, campaign_id, create_app
from labtwin_lake.consumer import Consumer

SAMPLE_DB = ROOT / "results" / "labtwin.sqlite"


class FakePublisher:
    def __init__(self):
        self.sent = []

    def publish(self, env):
        self.sent.append(env)

    def broker_ok(self):
        return True


@pytest.fixture(scope="module")
def client(tmp_path_factory):
    d = tmp_path_factory.mktemp("api")
    Consumer(d / "lake").consume(ROOT / "results" / "events.jsonl.gz")
    art = d / "artifacts"
    art.mkdir()
    for h, content in sqlite3.connect(SAMPLE_DB).execute("SELECT hash, content FROM artifacts"):
        (art / h).write_bytes(content if isinstance(content, bytes) else content.encode())
    s = Settings()
    s.lake, s.artifacts = d / "lake", art
    pub = FakePublisher()
    c = TestClient(create_app(s, pub))
    c.publisher = pub
    c.app_state_lake = d / "lake"
    return c


def test_campaign_ids_match_the_javascript_pipeline():
    assert campaign_id(7) == "lt-7-cb67afc3"   # the id src/pipeline/pipeline.js gives seed 7


def test_campaign_view_summarizes_the_runs(client):
    v = client.get("/campaigns/lt-7-cb67afc3").json()
    assert v["runs_total"] == 12 and v["accepted"] + v["quarantined"] == 12
    assert v["decisions_done"] == 10
    best = v["best_in_spec"]
    assert best and abs(best["conv_gc"] - 0.6) <= 0.015 and best["etcl_ratio"] <= 0.005
    assert client.get("/campaigns").json() == [{"campaign_id": "lt-7-cb67afc3", "status": "running", "runs_total": 12}]


def test_lineage_runs_from_decision_to_verified_raw_files(client):
    run_id = client.get("/campaigns/lt-7-cb67afc3").json()["runs"][0]["run_id"]
    lin = client.get(f"/runs/{run_id}/lineage").json()
    assert lin["decision"]["decision_id"] == run_id.rsplit("-a", 1)[0]
    assert lin["command"]["command_id"].endswith("-cmd") and lin["telemetry_readings"] > 0
    assert len(lin["quality"]["checks"]) == 10
    assert set(lin["measurement"]["derived_from"]) == {f["sha256"] for f in lin["raw_files"].values()}
    for f in lin["raw_files"].values():
        r = client.get(f["url"])
        assert r.status_code == 200 and hashlib.sha256(r.content).hexdigest() == f["sha256"]


def test_a_tampered_raw_file_is_refused(client, tmp_path):
    run_id = client.get("/campaigns/lt-7-cb67afc3").json()["runs"][0]["run_id"]
    sha = client.get(f"/runs/{run_id}/lineage").json()["raw_files"]["peaks_sha256"]["sha256"]
    s = Settings()
    s.lake, s.artifacts = tmp_path, tmp_path
    (tmp_path / sha).write_text("not the original bytes")
    r = TestClient(create_app(s, FakePublisher())).get(f"/artifacts/{sha}")
    assert r.status_code == 500


def test_starting_a_campaign_publishes_one_event(client):
    r = client.post("/campaigns", json={"seed": 42, "decisions": 5, "optimizer": "hybrid"})
    assert r.status_code == 202 and r.headers["location"] == "/campaigns/lt-42-cb67afc3"
    env = client.publisher.sent[-1]
    assert env["topic"] == "lab.campaign" and env["key"] == "lt-42-cb67afc3"
    assert {k: env["payload"][k] for k in ("seed", "decisions", "fault_rate", "optimizer")} == {"seed": 42, "decisions": 5, "fault_rate": 0.3, "optimizer": "hybrid"}
    assert client.get("/campaigns/lt-42-cb67afc3").json()["status"] == "queued"


def test_requests_are_validated(client):
    assert client.post("/campaigns", json={"seed": 7}).status_code == 409          # exists in the lake
    assert client.post("/campaigns", json={"seed": 43, "decisions": 99}).status_code == 422
    assert client.post("/campaigns", json={"seed": 43, "optimizer": "magic"}).status_code == 422
    assert client.get("/runs/nope").status_code == 404
    assert client.get("/artifacts/xyz").status_code == 422


def test_quality_and_health(client):
    q = client.get("/quality").json()
    assert {c["check_id"] for c in q["check_stats"]} >= {"mass_balance", "gc_internal_standard"}
    assert sum(d["runs"] for d in q["daily_quality"]) == 12
    assert client.get("/health").json()["broker"] == "ok"
    assert client.get("/openapi.json").json()["info"]["title"] == "LabTwin API"


# ---------- API & validation layer ----------

GOOD = {"conditions": {"T": 80, "tau": 12, "ratio": 3, "cat": 2}}


def test_validate_reports_margins_without_queuing(client):
    before = len(client.publisher.sent)
    r = client.post("/validate", json=GOOD).json()
    assert r["ok"] and r["derived"]["predicted_pressure_bar_g"] < 10 and 0 < r["derived"]["boiling_margin"] < 1
    bad = client.post("/validate", json={"conditions": {"T": 150, "tau": 10, "ratio": 2, "cat": 2}}).json()
    assert not bad["ok"] and {v["code"] for v in bad["violations"]} == {"T_RANGE", "BOILING"}
    assert len(client.publisher.sent) == before


def test_unsafe_jobs_never_reach_the_queue(client):
    before = len(client.publisher.sent)
    cases = [
        {"conditions": {"T": 150, "tau": 10, "ratio": 2, "cat": 2}},                                   # boils
        {"conditions": {"T": 60, "tau": 0.5, "ratio": 2, "cat": 2}},                                   # pumps can't deliver
        {"conditions": {"T": 25, "tau": 10, "ratio": 2, "cat": 2}, "reagents": {"B": "sodium_hypochlorite"}},  # chlorine gas
        {"conditions": {"T": 25, "tau": 10, "ratio": 2, "cat": 2}, "reagents": {"C": "sulfuric_acid_conc"}},   # attacks PEEK
    ]
    for job in cases:
        r = client.post("/jobs", json=job)
        assert r.status_code == 422 and r.json()["detail"]["violations"], job
        assert "nothing was queued" in r.json()["detail"]["message"]
    assert len(client.publisher.sent) == before


def test_schemas_are_strict(client):
    assert client.post("/jobs", json={"conditions": {"T": "80", "tau": 12, "ratio": 3, "cat": 2}}).status_code == 422   # string number
    assert client.post("/jobs", json={**GOOD, "priority": "high"}).status_code == 422                                  # unknown field
    assert client.post("/jobs", json={"conditions": {"T": 80, "tau": 12, "ratio": 3}}).status_code == 422             # missing field
    assert client.post("/campaigns", json={"seed": 44, "reagents": {"B": "methanol"}}).status_code == 422               # no validated model


def test_a_safe_job_is_queued_with_its_safety_margins(client):
    r = client.post("/jobs", json=GOOD, headers={"X-Tenant": "lab-a"})
    assert r.status_code == 202 and r.json()["safety"]["predicted_pressure_bar_g"] > 6.8
    env = client.publisher.sent[-1]
    assert env["payload"]["kind"] == "manual" and env["payload"]["tenant"] == "lab-a"
    assert env["payload"]["conditions"] == GOOD["conditions"]
    assert client.get(r.json()["status_url"], headers={"X-Tenant": "lab-a"}).json()["status"] == "queued"
    assert client.get(r.json()["status_url"], headers={"X-Tenant": "lab-b"}).status_code == 404     # other tenants can't see it


def test_api_keys_map_to_tenants(tmp_path):
    s = Settings()
    s.lake, s.artifacts = tmp_path, tmp_path
    s.api_keys = {"key-a": "lab-a", "key-b": "lab-b"}
    pub = FakePublisher()
    c = TestClient(create_app(s, pub))
    assert c.post("/jobs", json=GOOD).status_code == 401
    assert c.post("/jobs", json=GOOD, headers={"Authorization": "Bearer nope"}).status_code == 401
    r = c.post("/jobs", json=GOOD, headers={"Authorization": "Bearer key-a"})
    assert r.status_code == 202 and pub.sent[-1]["payload"]["tenant"] == "lab-a"
    assert [x["campaign_id"] for x in c.get("/campaigns", headers={"Authorization": "Bearer key-b"}).json()] == []
    assert len(c.get("/campaigns", headers={"Authorization": "Bearer key-a"}).json()) == 1


def test_the_envelope_is_published(client):
    s = client.get("/safety").json()
    assert s["envelope"]["rig"]["rated_pressure_bar_g"] == 10.0 and "sodium_hypochlorite" in s["reagents"]["reagents"]


# ---------- FAIR storage and provenance ----------

def test_a_run_is_published_as_an_ord_style_record_with_verifiable_raw_files(client):
    run_id = client.get("/campaigns/lt-7-cb67afc3").json()["runs"][0]["run_id"]
    rec = client.get(f"/runs/{run_id}/ord").json()
    assert rec["reaction_id"] == run_id and set(rec["inputs"]) == {"pump_A", "pump_B", "pump_C"}
    assert rec["inputs"]["pump_C"]["components"][0]["reaction_role"] == "CATALYST"
    assert rec["conditions"]["temperature"]["setpoint"]["units"] == "CELSIUS"
    ir = rec["outcomes"][0]["analyses"]["ir"]["data"]
    jdx = client.get(ir["url"])
    assert hashlib.sha256(jdx.content).hexdigest() == ir["sha256"]
    header = dict(line[2:].split("=", 1) for line in jdx.text.splitlines() if line.startswith("##") and "=" in line)
    assert header["JCAMP-DX"] == "4.24" and header["XUNITS"] == "1/CM" and header["YUNITS"] == "ABSORBANCE" and header["NPOINTS"] == "126"
    assert len(client.get("/campaigns/lt-7-cb67afc3/ord").json()["reactions"]) == 12


def test_datasets_are_versioned_by_content_and_verified(client, tmp_path):
    r = client.post("/datasets/features/versions")
    assert r.status_code == 201
    m = r.json()
    v = client.get("/campaigns/lt-7-cb67afc3").json()
    assert m["rows"] == v["accepted"] and m["version"] == 1 and m["license"] == "CC-BY-4.0"
    units = {c["name"]: c.get("unit") for c in m["columns"]}
    assert units["T_C"] == "degC" and units["etoac_mmol_h"] == "mmol/h" and m["provenance"]["lake_events"] > 0
    again = client.post("/datasets/features/versions")
    assert again.status_code == 200 and again.json()["created"] is False and again.json()["id"] == m["id"]   # same content, same version
    csv_rows = client.get("/datasets/features/versions/1/data?format=csv").text.strip().splitlines()
    assert len(csv_rows) == m["rows"] + 1
    pq_bytes = client.get("/datasets/features/versions/1/data?format=parquet").content
    assert hashlib.sha256(pq_bytes).hexdigest() == m["file_sha256"]
    rows = client.get("/datasets/features/versions/1/data?format=json").json()
    status = {r["run_id"]: r["status"] for r in v["runs"]}
    assert all(status[r["run_id"]] == "accepted" for r in rows)              # only data the twin may learn from
    assert client.post("/datasets/runs/versions").json()["rows"] == 12
    # the ML loop trains on a pinned, hash-checked version and records it
    lake = client.app_state_lake
    out = subprocess.run([sys.executable, str(ROOT / "scripts" / "train_from_dataset.py"), "--lake", str(lake), "--version", "1",
                          "--out", str(tmp_path / "card.json")], capture_output=True, text=True, check=True)
    card = json.loads((tmp_path / "card.json").read_text())
    assert card["trained_on"]["dataset"] == m["id"] and card["trained_on"]["content_sha256"] == m["content_sha256"]
    # tampering with a published version is detected
    path = lake / "datasets" / "dev" / "features" / "v0001" / "data.parquet"
    path.write_bytes(path.read_bytes()[:-10] + b"0123456789")
    assert client.get("/datasets/features/versions/1/data").status_code == 500
