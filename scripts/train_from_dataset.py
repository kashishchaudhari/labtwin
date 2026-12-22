"""The offline ML loop: train on a pinned dataset version and record exactly what it was.

Fetches a versioned feature table from the API (or reads it from the lake), checks its
content hash, fits a quadratic ridge model of GC conversion on the four controlled
inputs, scores it by leave-one-out cross-validation, and writes a model card that names
the dataset version and hash, so the result can be reproduced or audited later.

Usage: python scripts/train_from_dataset.py --api http://localhost:8000 [--version N] [--tenant dev]
       python scripts/train_from_dataset.py --lake stack-data/lake --version 1
"""
from __future__ import annotations

import argparse
import hashlib
import io
import json
import sys
from pathlib import Path

import numpy as np

ROOT = Path(__file__).resolve().parents[1]
INPUTS = ["T_C", "tau_min", "ratio", "cat_mol_pct"]
TARGET = "conv_gc"


def load(api: str | None, lake: str | None, version: int | None, tenant: str):
    import pyarrow.parquet as pq
    if api:
        import httpx
        h = {"X-Tenant": tenant}
        if version is None:
            version = httpx.get(f"{api}/datasets", headers=h).json()["features"][-1]["version"]
        manifest = httpx.get(f"{api}/datasets/features/versions/{version}", headers=h).json()
        raw = httpx.get(f"{api}/datasets/features/versions/{version}/data?format=parquet", headers=h).content
    else:
        sys.path.insert(0, str(ROOT / "lakehouse"))
        from labtwin_lake.datasets import read_version, versions
        version = version or versions(lake, tenant, "features")[-1]["version"]
        manifest, path = read_version(lake, tenant, "features", version)
        raw = path.read_bytes()
    if hashlib.sha256(raw).hexdigest() != manifest["file_sha256"]:
        raise SystemExit("dataset bytes don't match the manifest; refusing to train")
    table = pq.read_table(io.BytesIO(raw)).to_pydict()
    return manifest, table


def features(X: np.ndarray, mu: np.ndarray, sd: np.ndarray) -> np.ndarray:
    Z = (X - mu) / sd
    cols = [np.ones(len(Z))] + [Z[:, i] for i in range(Z.shape[1])]
    cols += [Z[:, i] * Z[:, j] for i in range(Z.shape[1]) for j in range(i, Z.shape[1])]
    return np.column_stack(cols)


def fit(X, y, lam):
    mu, sd = X.mean(0), X.std(0) + 1e-9
    F = features(X, mu, sd)
    B = np.linalg.solve(F.T @ F + lam * np.eye(F.shape[1]), F.T @ y)
    return lambda Xn: features(Xn, mu, sd) @ B


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--api")
    ap.add_argument("--lake")
    ap.add_argument("--version", type=int)
    ap.add_argument("--tenant", default="dev")
    ap.add_argument("--out", default=str(ROOT / "results" / "model_card.json"))
    a = ap.parse_args()
    manifest, t = load(a.api, a.lake, a.version, a.tenant)
    X = np.column_stack([np.asarray(t[c], float) for c in INPUTS])
    y = np.asarray(t[TARGET], float)
    n = len(y)
    if n < 6:
        raise SystemExit(f"{manifest['id']} has {n} rows; need at least 6 to cross-validate")
    lam = 1.0
    loo = np.array([fit(np.delete(X, i, 0), np.delete(y, i), lam)(X[i:i + 1])[0] - y[i] for i in range(n)])
    baseline = np.array([np.delete(y, i).mean() - y[i] for i in range(n)])
    card = {
        "model": "quadratic ridge regression (lambda=1, standardized inputs)",
        "target": TARGET, "inputs": INPUTS,
        "trained_on": {"dataset": manifest["id"], "content_sha256": manifest["content_sha256"], "rows": n,
                       "code_revision": manifest["provenance"]["code_revision"]},
        "leave_one_out": {"rmse_points": round(float(np.sqrt((loo**2).mean())) * 100, 2),
                          "mean_predictor_rmse_points": round(float(np.sqrt((baseline**2).mean())) * 100, 2)},
    }
    Path(a.out).write_text(json.dumps(card, indent=2) + "\n")
    print(json.dumps(card, indent=2))


if __name__ == "__main__":
    main()
