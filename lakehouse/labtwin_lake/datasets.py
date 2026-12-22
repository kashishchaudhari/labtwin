"""Versioned datasets: immutable, content-addressed snapshots of a gold table.

    lake/datasets/<tenant>/<name>/v0001/data.parquet
                                       /manifest.json

A version is created only if the content changed (the content hash is computed over a
canonical serialization of the sorted rows, so it doesn't depend on Parquet encoding).
The manifest records the data dictionary, row count, the lake checkpoint the snapshot
was taken from, the contract versions in force and the code revision: enough to find,
cite and reproduce exactly what a model was trained on.
"""
from __future__ import annotations

import hashlib
import json
import os
import subprocess
from datetime import datetime, timezone
from pathlib import Path

from .query import connect

ROOT = Path(__file__).resolve().parents[2]
CONTRACTS = ROOT / "contracts"
DICTIONARY = json.loads((CONTRACTS / "features.json").read_text())


def _source_sql(con, name: str, tenant: str | None) -> str:
    have = {r[0] for r in con.execute("SELECT view_name FROM duckdb_views() WHERE NOT internal").fetchall()}
    tenant_filter = ""
    if tenant is not None and "campaign_requests" in have:
        tenant_filter = f"AND s.campaign_id IN (SELECT key FROM campaign_requests WHERE tenant = '{tenant.replace(chr(39), '')}')"
    if name == "features":
        cols = ", ".join(f"s.{c}" for c in DICTIONARY["columns"])
        return f"""SELECT {cols} FROM run_summary s
                   WHERE s.status = 'accepted' AND s.used_for_learning {tenant_filter} ORDER BY s.run_id"""
    if name == "runs":
        return f"SELECT s.* FROM run_summary s WHERE TRUE {tenant_filter} ORDER BY s.run_id"
    raise KeyError(f"unknown dataset {name!r} (features, runs)")


def _canonical_hash(rows: list[tuple], columns: list[str]) -> str:
    h = hashlib.sha256(json.dumps(columns).encode())
    for r in rows:
        h.update(json.dumps([v.isoformat() if hasattr(v, "isoformat") else v for v in r], default=str).encode())
        h.update(b"\n")
    return h.hexdigest()


def _code_revision() -> str | None:
    if os.environ.get("LABTWIN_REVISION"):
        return os.environ["LABTWIN_REVISION"]
    try:
        return subprocess.run(["git", "rev-parse", "HEAD"], cwd=ROOT, capture_output=True, text=True, timeout=5).stdout.strip() or None
    except (OSError, subprocess.SubprocessError):
        return None


def dataset_dir(lake: Path, tenant: str, name: str) -> Path:
    return Path(lake) / "datasets" / tenant / name


def versions(lake: str | Path, tenant: str, name: str) -> list[dict]:
    d = dataset_dir(Path(lake), tenant, name)
    if not d.exists():
        return []
    return [json.loads((v / "manifest.json").read_text()) for v in sorted(d.glob("v*")) if (v / "manifest.json").exists()]


def create_version(lake: str | Path, name: str = "features", tenant: str = "dev", scope_by_tenant: bool = True) -> tuple[dict, bool]:
    """Snapshot a gold table. Returns (manifest, created); created=False if nothing changed."""
    lake = Path(lake)
    con = connect(lake, live_gold=True)
    sql = _source_sql(con, name, tenant if scope_by_tenant else None)
    cur = con.execute(sql)
    columns = [d[0] for d in cur.description]
    rows = cur.fetchall()
    content = _canonical_hash(rows, columns)
    existing = versions(lake, tenant, name)
    if existing and existing[-1]["content_sha256"] == content:
        return existing[-1], False

    n = len(existing) + 1
    vdir = dataset_dir(lake, tenant, name) / f"v{n:04d}"
    tmp = vdir.with_name(vdir.name + ".tmp")
    tmp.mkdir(parents=True, exist_ok=True)
    con.execute(f"COPY ({sql}) TO '{(tmp / 'data.parquet').as_posix()}' (FORMAT PARQUET, COMPRESSION ZSTD)")
    ckpt = lake / "_state" / "checkpoint.json"
    state = json.loads(ckpt.read_text()) if ckpt.exists() else {}
    safety = json.loads((CONTRACTS / "safety.json").read_text())
    manifest = {
        "dataset": name, "tenant": tenant, "version": n, "id": f"{tenant}/{name}/v{n:04d}",
        "content_sha256": content, "file_sha256": hashlib.sha256((tmp / "data.parquet").read_bytes()).hexdigest(),
        "rows": len(rows), "created_at": datetime.now(timezone.utc).isoformat(),
        "parent": existing[-1]["id"] if existing else None,
        "license": DICTIONARY["license"],
        "columns": [{"name": c, **DICTIONARY["columns"].get(c, {})} for c in columns],
        "description": DICTIONARY["doc"] if name == "features" else "Every run with its verdict, quality checks and lineage.",
        "provenance": {
            "source": state.get("source"), "lake_position": state.get("position"), "lake_events": state.get("lines"),
            "query": " ".join(sql.split()),
            "code_revision": _code_revision(),
            "contracts": {f.name: hashlib.sha256(f.read_bytes()).hexdigest()[:16] for f in sorted(CONTRACTS.glob("*.json"))},
            "safety_envelope_version": safety["version"],
        },
        "formats": ["parquet", "csv", "json"],
    }
    (tmp / "manifest.json").write_text(json.dumps(manifest, indent=2, default=str))
    tmp.rename(vdir)  # a version appears all at once or not at all
    return manifest, True


def read_version(lake: str | Path, tenant: str, name: str, version: int) -> tuple[dict, Path]:
    vdir = dataset_dir(Path(lake), tenant, name) / f"v{version:04d}"
    manifest = json.loads((vdir / "manifest.json").read_text())
    data = vdir / "data.parquet"
    if hashlib.sha256(data.read_bytes()).hexdigest() != manifest["file_sha256"]:
        raise ValueError(f"{manifest['id']}: data file does not match its manifest")
    return manifest, data
