"""LabTwin API.

Writes go to the broker (a campaign request is an event on `lab.campaign`; the planner
service picks it up). Reads come from the lake, which the lake consumer keeps up to
date from the broker. The API never talks to the services directly.

Run:  uvicorn labtwin_api.app:app --port 8000   (from api/, with lakehouse/ importable)
Env:  KAFKA_BOOTSTRAP, TOPIC_PREFIX, LAKE_DIR, ARTIFACT_DIR
"""
from __future__ import annotations

import hashlib
import json
import os
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Literal

import uuid

from fastapi import Depends, FastAPI, Header, HTTPException, Response
from fastapi.responses import JSONResponse, PlainTextResponse
from pydantic import BaseModel, ConfigDict, Field

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "lakehouse"))
from labtwin_lake.datasets import create_version, read_version, versions  # noqa: E402
from labtwin_lake.lifecycle import check_history  # noqa: E402
from labtwin_lake.query import connect  # noqa: E402

from .ord import run_record  # noqa: E402
from .safety import REAGENTS, SAFETY, STANDARD_REAGENTS, validate_job  # noqa: E402

# Must match DEFAULT_SPEC in src/twin/planner.js; campaign ids hash it (tested).
DEFAULT_SPEC = {"target": 0.6, "tol": 0.015, "maxEtCl": 0.005}
OPTIMIZERS = ("twin", "gp", "hybrid", "random")
ARTIFACT_TYPES = {"ir_sha256": "chemical/x-jcamp-dx", "gc_sha256": "text/csv", "peaks_sha256": "application/json"}


def stable_json(v) -> str:
    """Same bytes as stableJson() in src/data/hash.js for the spec's plain numbers."""
    return json.dumps(v, sort_keys=True, separators=(",", ":"))


def campaign_id(seed: int) -> str:
    return f"lt-{seed}-{hashlib.sha256(stable_json(DEFAULT_SPEC).encode()).hexdigest()[:8]}"


class Settings:
    def __init__(self):
        self.bootstrap = os.environ.get("KAFKA_BOOTSTRAP", "localhost:19092")
        self.prefix = os.environ.get("TOPIC_PREFIX", "")
        self.lake = Path(os.environ.get("LAKE_DIR", "lake"))
        self.artifacts = Path(os.environ.get("ARTIFACT_DIR", "artifacts"))
        # "tenant:key,tenant:key". Unset = open development mode (tenant from X-Tenant, default "dev").
        self.api_keys = {k: t for t, k in (pair.split(":", 1) for pair in os.environ.get("LABTWIN_API_KEYS", "").split(",") if ":" in pair)}


class KafkaPublisher:
    """Publishes campaign requests. Replaced by a fake in unit tests."""

    def __init__(self, settings: Settings):
        from confluent_kafka import Producer
        self.settings = settings
        self.p = Producer({"bootstrap.servers": settings.bootstrap, "enable.idempotence": True})

    def publish(self, env: dict) -> None:
        err = []
        self.p.produce(self.settings.prefix + env["topic"], key=env["key"].encode(), value=json.dumps(env).encode(),
                       on_delivery=lambda e, m: e and err.append(e))
        if self.p.flush(10) or err:
            raise HTTPException(503, f"broker did not acknowledge the request: {err or 'timeout'}")

    def broker_ok(self) -> bool:
        try:
            self.p.list_topics(timeout=3)
            return True
        except Exception:
            return False


class Strict(BaseModel):
    # unknown fields, strings for numbers, NaN and infinity are all refused
    model_config = ConfigDict(extra="forbid", strict=True, allow_inf_nan=False)


class Reagents(Strict):
    A: str = Field("acetic_acid", description="stock on pump A (see GET /safety for the registry)")
    B: str = Field("ethanol", description="stock on pump B")
    C: str = Field("hcl_ethanol_1p25M", description="stock on pump C (catalyst)")


class Conditions(Strict):
    T: float = Field(description="reactor temperature, degC")
    tau: float = Field(description="residence time, min")
    ratio: float = Field(description="ethanol : acetic acid molar ratio")
    cat: float = Field(description="HCl, mol% of acetic acid")


class CampaignRequest(Strict):
    seed: int = Field(ge=0, le=1_000_000, description="seeds the simulated plant; also names the campaign")
    decisions: int = Field(10, ge=1, le=40, description="experiments the optimizer may choose")
    fault_rate: float = Field(0.3, ge=0, le=1, description="chance of an injected instrument fault per decision")
    optimizer: Literal["twin", "gp", "hybrid", "random"] = "twin"
    reagents: Reagents = Reagents()


class JobRequest(Strict):
    """One experiment at conditions you choose."""
    conditions: Conditions
    reagents: Reagents = Reagents()
    plant_seed: int = Field(1, ge=0, le=1_000_000, description="seeds the simulated plant's noise")


def create_app(settings: Settings | None = None, publisher=None) -> FastAPI:
    settings = settings or Settings()
    app = FastAPI(title="LabTwin API", version="0.4.0",
                  description="Start closed-loop campaigns on the LabTwin pipeline and query results with full lineage.")
    state = {"publisher": publisher, "pending": {}}

    def tenant(authorization: str | None = Header(None), x_tenant: str | None = Header(None)) -> str:
        if settings.api_keys:
            key = (authorization or "").removeprefix("Bearer ").strip()
            if key not in settings.api_keys:
                raise HTTPException(401, "missing or unknown API key", headers={"WWW-Authenticate": "Bearer"})
            return settings.api_keys[key]
        return x_tenant or "dev"

    def refuse(res):
        return JSONResponse(status_code=422, content={"detail": {
            "message": "rejected by the safety envelope; nothing was queued",
            "envelope_version": res["envelope_version"], "violations": res["violations"]}})

    def enqueue(cid, payload, publisher):
        now = datetime.now(timezone.utc)
        env = {"topic": "lab.campaign", "key": cid, "offset": int(time.time() * 1000),
               "event_time": now.isoformat().replace("+00:00", "Z"), "produced_at_ms": now.timestamp() * 1000,
               "payload": {"campaign_id": cid, "request_id": f"req-{uuid.uuid4().hex[:12]}", **payload}}
        publisher.publish(env)
        state["pending"][cid] = payload

    def pub():
        if state["publisher"] is None:
            state["publisher"] = KafkaPublisher(settings)
        return state["publisher"]

    def lake():
        return connect(settings.lake, live_gold=True)

    def has(con, view):
        return con.execute("SELECT count(*) FROM duckdb_views() WHERE view_name = ?", [view]).fetchone()[0] > 0

    def rows(con, sql, params=()):
        cur = con.execute(sql, list(params))
        cols = [d[0] for d in cur.description]
        return [dict(zip(cols, (v.isoformat() if isinstance(v, datetime) else v for v in r))) for r in cur.fetchall()]

    def owner(con, cid):
        if cid in state["pending"]:
            return state["pending"][cid].get("tenant")
        if has(con, "campaign_requests"):
            r = con.execute("SELECT tenant FROM campaign_requests WHERE key = ?", [cid]).fetchone()
            if r:
                return r[0]
        return None

    def campaign_view(con, cid):
        requested = rows(con, "SELECT * FROM campaign_requests WHERE key = ?", [cid]) if has(con, "campaign_requests") else []
        statuses = rows(con, "SELECT * FROM campaign_status WHERE key = ? ORDER BY topic_offset", [cid]) if has(con, "campaign_status") else []
        runs = rows(con, "SELECT * FROM run_summary WHERE campaign_id = ? ORDER BY decision_seq, attempt", [cid]) if has(con, "run_summary") else []
        if not requested and not statuses and not runs:
            if cid in state["pending"]:
                return {"campaign_id": cid, "status": "queued", "request": state["pending"][cid], "runs": []}
            return None
        final = next((s for s in statuses if s["status"] in ("completed", "rejected")), None)
        status = final["status"] if final else ("running" if statuses or runs else "queued")
        spec = DEFAULT_SPEC
        in_spec = [r for r in runs if r["status"] == "accepted" and abs(r["conv_gc"] - spec["target"]) <= spec["tol"]
                   and r["etcl_ratio"] <= spec["maxEtCl"]]
        best = max(in_spec, key=lambda r: r["etoac_mmol_h"], default=None)
        req = requested[0] if requested else state["pending"].get(cid, {})
        return {
            "campaign_id": cid, "status": status, "detail": final.get("detail") if final else None,
            "kind": req.get("kind") or "campaign", "tenant": req.get("tenant"),
            "request": {k: req.get(k) for k in ("seed", "decisions", "fault_rate", "optimizer")},
            "decisions_done": max((r["decision_seq"] for r in runs), default=0),
            "runs_total": len(runs), "accepted": sum(r["status"] == "accepted" for r in runs),
            "quarantined": sum(r["status"] == "quarantined" for r in runs),
            "best_in_spec": None if not best else {"run_id": best["run_id"], "conv_gc": best["conv_gc"],
                                                   "etcl_ratio": best["etcl_ratio"], "etoac_mmol_h": best["etoac_mmol_h"]},
            "runs": [{k: r[k] for k in ("run_id", "decision_seq", "attempt", "status", "injected_fault", "optimizer", "T_C",
                                        "tau_min", "ratio", "cat_mol_pct", "conv_gc", "etcl_ratio", "etoac_mmol_h", "failed_checks")}
                     for r in runs],
        }

    @app.get("/safety", summary="The safety envelope and reagent registry every job is checked against")
    def safety():
        return {"envelope": SAFETY, "reagents": REAGENTS, "standard_reagents": STANDARD_REAGENTS}

    @app.post("/validate", summary="Dry-run a job against the safety envelope (nothing is queued)")
    def validate(job: JobRequest, who: str = Depends(tenant)):
        return validate_job(job.conditions.model_dump(), job.reagents.model_dump())

    @app.post("/jobs", status_code=202, summary="Queue one experiment at the conditions you choose",
              responses={422: {"description": "schema error, or the job violates the safety envelope"}})
    def start_job(job: JobRequest, response: Response, who: str = Depends(tenant), publisher=Depends(pub)):
        res = validate_job(job.conditions.model_dump(), job.reagents.model_dump())
        if not res["ok"]:
            return refuse(res)
        cid = f"job{uuid.uuid4().hex[:10]}"
        enqueue(cid, {"kind": "manual", "tenant": who, "seed": job.plant_seed, "decisions": 1, "fault_rate": 0.0,
                      "optimizer": "twin", "conditions": job.conditions.model_dump(), "reagents": job.reagents.model_dump()}, publisher)
        response.headers["Location"] = f"/campaigns/{cid}"
        return {"campaign_id": cid, "status": "queued", "status_url": f"/campaigns/{cid}", "safety": res["derived"]}

    @app.post("/campaigns", status_code=202, summary="Start a closed-loop campaign",
              responses={409: {"description": "campaign exists"}, 422: {"description": "schema or safety violation"}})
    def start_campaign(req: CampaignRequest, response: Response, who: str = Depends(tenant), publisher=Depends(pub)):
        # The optimizers' search box is checked against the envelope by the tests; here the
        # reagent set is checked, using the standard first run as the probe.
        res = validate_job({"T": 60, "tau": 10, "ratio": 2, "cat": 2}, req.reagents.model_dump())
        if not res["ok"]:
            return refuse(res)
        cid = campaign_id(req.seed)
        con = lake()
        if cid in state["pending"] or campaign_view(con, cid) is not None:
            raise HTTPException(409, f"campaign {cid} already exists; use another seed")
        enqueue(cid, {"kind": "campaign", "tenant": who, **req.model_dump()}, publisher)
        response.headers["Location"] = f"/campaigns/{cid}"
        return {"campaign_id": cid, "status": "queued", "status_url": f"/campaigns/{cid}"}

    @app.get("/campaigns", summary="List your campaigns and jobs")
    def list_campaigns(who: str = Depends(tenant)):
        con = lake()
        ids = set(state["pending"])
        for view, col in (("campaign_requests", "key"), ("run_summary", "campaign_id")):
            if has(con, view):
                ids |= {r[0] for r in con.execute(f"SELECT DISTINCT {col} FROM {view}").fetchall()}
        out = []
        for cid in sorted(ids):
            if owner(con, cid) not in (who, None):
                continue
            v = campaign_view(con, cid)
            out.append({k: v[k] for k in ("campaign_id", "status") } | {"runs_total": len(v["runs"])})
        return out

    @app.get("/campaigns/{cid}", summary="Campaign status, runs and best in-spec result")
    def get_campaign(cid: str, who: str = Depends(tenant)):
        con = lake()
        v = campaign_view(con, cid)
        if v is None or owner(con, cid) not in (who, None):
            raise HTTPException(404, f"no campaign {cid}")
        return v

    @app.get("/runs/{run_id}", summary="One run, as in the gold run summary")
    def get_run(run_id: str):
        con = lake()
        r = rows(con, "SELECT * FROM run_summary WHERE run_id = ?", [run_id]) if has(con, "run_summary") else []
        if not r:
            raise HTTPException(404, f"no run {run_id}")
        return r[0]

    @app.get("/runs/{run_id}/lineage", summary="Decision -> command -> run -> raw files -> checks -> measurement")
    def lineage(run_id: str):
        con = lake()
        run = rows(con, "SELECT * FROM runs WHERE run_id = ?", [run_id]) if has(con, "runs") else []
        if not run:
            raise HTTPException(404, f"no run {run_id}")
        run = run[0]
        one = lambda view, sql, p: (rows(con, sql, p) or [None])[0] if has(con, view) else None  # noqa: E731
        decision = one("decisions", "SELECT * FROM decisions WHERE decision_id = ?", [run["decision_id"]])
        command = one("commands", "SELECT * FROM commands WHERE decision_id = ?", [run["decision_id"]])
        inst = one("instruments", "SELECT * FROM instruments WHERE key = ?", [run_id])
        quality = one("quality", "SELECT * FROM quality WHERE key = ?", [run_id])
        meas = one("measurements", "SELECT * FROM measurements WHERE key = ?", [run_id])
        steady = one("steady", "SELECT * FROM steady WHERE key = ?", [run_id])
        n_tel = con.execute("SELECT count(*) FROM telemetry WHERE run_id = ?", [run_id]).fetchone()[0] if has(con, "telemetry") else 0
        devices = rows(con, "SELECT device, state, setpoint, unit, t_min FROM device_events WHERE key = ? ORDER BY t_min, device", [run_id]) if has(con, "device_events") else []
        chrom = one("chromatograms", "SELECT injected_at_min, completed_at_min, gc_clock_injected_at, trace_points FROM chromatograms WHERE key = ?", [run_id])
        n_spec = con.execute("SELECT count(*) FROM spectra WHERE key = ?", [run_id]).fetchone()[0] if has(con, "spectra") else 0
        artifacts = {k: {"sha256": inst[k], "media_type": t, "url": f"/artifacts/{inst[k]}"} for k, t in ARTIFACT_TYPES.items()} if inst else {}
        return {
            "run_id": run_id, "status": run["status"], "attempt": run["attempt"], "injected_fault": run["injected_fault"],
            "calibration_id": run["calibration_id"],
            "decision": decision and {k: decision[k] for k in ("decision_id", "seq", "optimizer", "reason", "T_C", "tau_min", "ratio", "cat_mol_pct", "predicted_conversion")},
            "command": command and {k: command[k] for k in ("command_id", "q_a_ml_min", "q_b_ml_min", "q_c_ml_min", "t_set_c")},
            "telemetry_readings": n_tel,
            "device_log": devices,
            "streams": {"ftir_spectra": n_spec, "chromatogram": chrom},
            "steady_state": steady and {"steady_at_min": steady["steady_at_min"], "spikes_removed": steady["spikes_removed"]},
            "raw_files": artifacts,
            "quality": quality and {"status": quality["status"], "checks": json.loads(quality["checks_json"])},
            "measurement": meas and {k: meas[k] for k in ("conv_gc", "conv_ir", "etcl_ratio", "etoac_mmol_h", "used_for_learning")}
                           | {"derived_from": meas["derived_from"].split(",")},
        }

    @app.get("/runs/{run_id}/spectra", summary="The run's inline FTIR stream (absorbance vs wavenumber)")
    def spectra(run_id: str, every: int = 1, who: str = Depends(tenant)):
        con = lake()
        if every < 1:
            raise HTTPException(422, "every must be >= 1")
        if not has(con, "spectra"):
            raise HTTPException(404, f"no spectra for run {run_id}")
        fr = rows(con, "SELECT seq, t_min, absorbance FROM spectra WHERE key = ? ORDER BY seq", [run_id])
        if not fr:
            raise HTTPException(404, f"no spectra for run {run_id}")
        axis = list(range(1600, 1852, 2))
        return {"run_id": run_id, "axis_cm1": axis, "frames_total": len(fr), "frames": fr[::every]}

    def history(con, entity, key):
        if not has(con, "state_transitions"):
            return []
        return rows(con, """SELECT from_state AS "from", to_state AS "to", at_ms, reason, queue_wait_ms, dispatch_seq
                            FROM state_transitions WHERE entity = ? AND key = ? ORDER BY at_ms, topic_offset""", [entity, key])

    @app.get("/runs/{run_id}/history", summary="The run's path through the state machine, checked against the contract")
    def run_history(run_id: str, who: str = Depends(tenant)):
        con = lake()
        h = history(con, "run", run_id)
        if not h:
            raise HTTPException(404, f"no recorded history for run {run_id}")
        cid = h and con.execute("SELECT campaign_id FROM state_transitions WHERE key = ? LIMIT 1", [run_id]).fetchone()[0]
        if owner(con, cid) not in (who, None):
            raise HTTPException(404, f"no recorded history for run {run_id}")
        problems = check_history("run", [(x["from"], x["to"]) for x in h], require_terminal=False)
        return {"run_id": run_id, "state": h[-1]["to"], "legal": not problems, "problems": problems, "transitions": h}

    @app.get("/campaigns/{cid}/history", summary="The campaign's path through the state machine")
    def campaign_history(cid: str, who: str = Depends(tenant)):
        con = lake()
        if owner(con, cid) not in (who, None):
            raise HTTPException(404, f"no campaign {cid}")
        h = history(con, "campaign", cid)
        if not h:
            raise HTTPException(404, f"no recorded history for campaign {cid}")
        problems = check_history("campaign", [(x["from"], x["to"]) for x in h], require_terminal=False)
        return {"campaign_id": cid, "state": h[-1]["to"], "legal": not problems, "problems": problems, "transitions": h}

    @app.get("/queue", summary="The rig's queue: what is running and what is waiting, per tenant")
    def queue(who: str = Depends(tenant)):
        con = lake()
        if not has(con, "run_lifecycle"):
            return {"running": None, "waiting": []}
        lc = rows(con, "SELECT * FROM run_lifecycle WHERE final_state IS NULL ORDER BY requested_ms")
        mine = lambda r: r["tenant"] in (who, None)  # noqa: E731
        running = next((r for r in lc if r["scheduled_ms"] is not None), None)
        waiting = [r for r in lc if r["scheduled_ms"] is None]
        return {"running": running if running and mine(running) else ({"run_id": "(another tenant)"} if running else None),
                "waiting": [{"run_id": r["run_id"], "campaign_id": r["campaign_id"], "requested_ms": r["requested_ms"]} for r in waiting if mine(r)],
                "waiting_other_tenants": sum(not mine(r) for r in waiting)}

    # ---------- FAIR: standard records, versioned datasets ----------

    def reagents_of(con, cid):
        if has(con, "campaign_requests"):
            r = con.execute("SELECT reagents_json FROM campaign_requests WHERE key = ?", [cid]).fetchone()
            if r and r[0]:
                return json.loads(r[0])
        return dict(STANDARD_REAGENTS)

    @app.get("/runs/{run_id}/ord", summary="The run as an Open Reaction Database-style record, with links to its raw files")
    def run_ord(run_id: str, who: str = Depends(tenant)):
        con = lake()
        run = get_run(run_id)
        if owner(con, run["campaign_id"]) not in (who, None):
            raise HTTPException(404, f"no run {run_id}")
        lin = lineage(run_id)
        lin["lifecycle"] = [(t["from"], t["to"]) for t in history(con, "run", run_id)]
        return run_record(run, lin, reagents_of(con, run["campaign_id"]))

    @app.get("/campaigns/{cid}/ord", summary="Every run of a campaign as ORD-style records")
    def campaign_ord(cid: str, who: str = Depends(tenant)):
        v = get_campaign(cid, who)
        return {"campaign_id": cid, "status": v["status"], "request": v["request"],
                "reactions": [run_ord(r["run_id"], who) for r in v["runs"]]}

    @app.get("/datasets", summary="Your versioned datasets")
    def list_datasets(who: str = Depends(tenant)):
        return {name: [{k: m[k] for k in ("id", "version", "rows", "content_sha256", "created_at")} for m in versions(settings.lake, who, name)]
                for name in ("features", "runs")}

    @app.post("/datasets/{name}/versions", summary="Snapshot a dataset (new version only if the content changed)")
    def snapshot(name: Literal["features", "runs"], response: Response, who: str = Depends(tenant)):
        if not (settings.lake / "silver" / "runs").exists():
            raise HTTPException(409, "the lake has no runs yet")
        manifest, created = create_version(settings.lake, name, who)
        response.status_code = 201 if created else 200
        return {"created": created, **manifest}

    @app.get("/datasets/{name}/versions/{version}", summary="A version's manifest: data dictionary, provenance, hashes")
    def dataset_manifest(name: Literal["features", "runs"], version: int, who: str = Depends(tenant)):
        try:
            return read_version(settings.lake, who, name, version)[0]
        except FileNotFoundError:
            raise HTTPException(404, f"no version {version} of {name}") from None

    @app.get("/datasets/{name}/versions/{version}/data", summary="The data, verified against its manifest (parquet, csv or json)")
    def dataset_data(name: Literal["features", "runs"], version: int, format: Literal["parquet", "csv", "json"] = "csv",
                     who: str = Depends(tenant)):
        try:
            manifest, path = read_version(settings.lake, who, name, version)
        except FileNotFoundError:
            raise HTTPException(404, f"no version {version} of {name}") from None
        except ValueError as e:
            raise HTTPException(500, str(e)) from None
        headers = {"X-Dataset-Id": manifest["id"], "X-Content-SHA256": manifest["content_sha256"]}
        if format == "parquet":
            return Response(path.read_bytes(), media_type="application/vnd.apache.parquet", headers=headers)
        import duckdb
        cur = duckdb.connect().execute(f"SELECT * FROM read_parquet('{path.as_posix()}')")
        cols = [d[0] for d in cur.description]
        data = cur.fetchall()
        if format == "json":
            return JSONResponse([dict(zip(cols, (x.isoformat() if hasattr(x, "isoformat") else x for x in r))) for r in data], headers=headers)
        import csv
        import io
        buf = io.StringIO()
        w = csv.writer(buf)
        w.writerow(cols)
        w.writerows(data)
        return PlainTextResponse(buf.getvalue(), media_type="text/csv", headers=headers)

    @app.get("/artifacts/{sha256}", summary="A raw instrument file, verified against its hash", response_class=PlainTextResponse)
    def artifact(sha256: str):
        if len(sha256) != 64 or any(c not in "0123456789abcdef" for c in sha256):
            raise HTTPException(422, "not a SHA-256 hex digest")
        path = settings.artifacts / sha256
        if not path.exists():
            raise HTTPException(404, f"no artifact {sha256}")
        data = path.read_bytes()
        if hashlib.sha256(data).hexdigest() != sha256:
            raise HTTPException(500, "stored file does not match its hash")
        return PlainTextResponse(data.decode("utf-8"), headers={"X-Content-SHA256": sha256})

    @app.get("/quality", summary="How often each check fires; daily data-quality KPIs")
    def quality():
        con = lake()
        if not has(con, "run_summary"):
            return {"check_stats": [], "daily_quality": []}
        return {"check_stats": rows(con, "SELECT * FROM check_stats"), "daily_quality": rows(con, "SELECT * FROM daily_quality")}

    @app.get("/health", summary="Broker reachable, lake freshness")
    def health():
        ckpt = settings.lake / "_state" / "checkpoint.json"
        st = json.loads(ckpt.read_text()) if ckpt.exists() else None
        ok = state["publisher"].broker_ok() if state["publisher"] is not None else pub().broker_ok()
        return {"broker": "ok" if ok else "unreachable", "lake_batches": st["batches"] if st else 0,
                "lake_events": st["lines"] if st else 0,
                "lake_updated_s_ago": round(time.time() - ckpt.stat().st_mtime, 1) if st else None}

    return app


app = create_app()
