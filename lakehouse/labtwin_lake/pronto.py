"""Real data: the PRONTO multiphase flow facility (Cranfield University).

Stief et al., J. Process Control 79 (2019) 41-55, doi:10.1016/j.jprocont.2019.04.009
Data: doi:10.5281/zenodo.1341583, CC BY 4.0.

  * to_events(): DeltaV process CSVs -> the same JSON Lines event log the LabTwin
    rig produces, so real data goes through the same contract, lake and checks
  * windows(): fault/normal intervals from the facility's operation log
  * MSPC: principal-component monitoring (Hotelling T^2 + squared prediction error)
    learned from fault-free days, thresholds at the 99th percentile of normal data
"""
from __future__ import annotations

import csv
import gzip
import json
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np

from .contracts import channels

CONTRACT = "pronto_channels.json"


def read_day(path: str | Path) -> tuple[datetime, dict[str, np.ndarray]]:
    """One DeltaV export: header row with start time, tag row, label row, then 1 Hz rows.
    Columns are matched by DeltaV tag, which is unique; display labels are not."""
    start, cols, _ = read_day_with_schema(path)
    return start, cols


def schema_report(tag_row: list[str], contract: str = CONTRACT) -> dict:
    """Which contracted tags a file has, lacks, or repeats, plus tags we don't use."""
    want = {c["tag"]: k for k, c in channels(contract).items()}
    tags = [t.strip() for t in tag_row]
    return {
        "columns": len([t for t in tags if t]),
        "missing": sorted(k for t, k in want.items() if t not in tags),
        "duplicated": sorted(k for t, k in want.items() if tags.count(t) > 1),
        "unmapped_tags": sorted({t for t in tags if t and t not in want}),
    }


def read_day_with_schema(path: str | Path, contract: str = CONTRACT):
    with open(path, encoding="latin-1") as f:
        rows = list(csv.reader(f))
    start = datetime.strptime(rows[0][1].strip(), "%m/%d/%Y %H:%M").replace(tzinfo=timezone.utc)
    schema = schema_report(rows[1], contract)
    if schema["duplicated"]:
        raise ValueError(f"{path}: contracted tag appears twice: {schema['duplicated']}")
    tags = [t.strip() for t in rows[1]]
    idx = {k: tags.index(c["tag"]) for k, c in channels(contract).items() if c["tag"] in tags}
    data = [r for r in rows[3:] if len(r) > max(idx.values())]
    cols = {}
    for k, i in idx.items():
        vals = []
        for r in data:
            try:
                vals.append(float(r[i]))
            except ValueError:
                vals.append(np.nan)
        cols[k] = np.array(vals)
    return start, cols, schema


def to_events(days: dict[str, str | Path], out: str | Path) -> int:
    """Write every reading of every day as rig.telemetry events (gzip JSON Lines)."""
    n = 0
    with gzip.open(out, "wt", encoding="utf-8") as f:
        for day, path in days.items():
            start, cols = read_day(path)
            names = list(cols)
            length = len(cols[names[0]])
            key = f"pronto-{day}"
            for i in range(length):
                ts = (start + timedelta(seconds=i)).isoformat().replace("+00:00", "Z")
                for j, ch in enumerate(names):
                    v = cols[ch][i]
                    n += 1
                    f.write(json.dumps({
                        "topic": "rig.telemetry", "key": key, "offset": n, "event_time": ts, "produced_at_ms": 0,
                        "payload": {"seq": i * len(names) + j, "t_min": i / 60, "channel": ch, "value": None if np.isnan(v) else float(v)},
                    }) + "\n")
    return n


@dataclass
class Window:
    day: str
    test: str
    condition: str  # normal | air blockage | air leakage | diverted flow
    severity: str  # valve setting from the test name, e.g. "80" in 0907Test2_80
    start: datetime
    end: datetime


def labels_from_operation_log(xlsx: str | Path) -> list[dict]:
    """Test start times and conditions from the operation log (needs openpyxl)."""
    import openpyxl

    wb = openpyxl.load_workbook(xlsx, data_only=True)
    out = []
    for ws, day, date in [(wb.worksheets[0], "0907", "2017-09-07"), (wb.worksheets[1], "0911", "2017-09-11")]:
        for r in ws.iter_rows(values_only=True):
            a = r[0]
            if isinstance(a, str) and a.strip().lower() in {"normal", "air blockage", "air leakage", "diverted flow"}:
                test, t = r[1], r[2]
                out.append({"day": day, "date": date, "test": test, "condition": a.strip().lower(),
                            "severity": str(test).rsplit("_", 1)[-1] if "_" in str(test) else "n/a", "start": f"{date}T{t.strftime('%H:%M')}:00Z"})
    return out


def windows(labels: list[dict], day_end: dict[str, datetime]) -> list[Window]:
    """Each test lasts until the next one starts (or the day's data ends)."""
    res = []
    for day in sorted({l["day"] for l in labels}):
        ls = sorted((l for l in labels if l["day"] == day), key=lambda l: l["start"])
        for a, b in zip(ls, ls[1:] + [None]):
            s = datetime.fromisoformat(a["start"].replace("Z", "+00:00"))
            e = datetime.fromisoformat(b["start"].replace("Z", "+00:00")) if b else day_end[day]
            res.append(Window(day, a["test"], a["condition"], a["severity"], s, e))
    return res


class MSPC:
    """PCA monitoring. Fit on normal data only; flag samples whose T^2 or SPE exceeds
    the 99th percentile seen during normal operation."""

    def __init__(self, var_explained: float = 0.9, pct: float = 99.0):
        self.var_explained, self.pct = var_explained, pct

    def fit(self, X: np.ndarray) -> "MSPC":
        self.mu, self.sd = X.mean(0), X.std(0)
        self.sd[self.sd < 1e-9] = 1.0
        Z = (X - self.mu) / self.sd
        _, s, vt = np.linalg.svd(Z, full_matrices=False)
        var = s**2 / (len(Z) - 1)
        self.k = int(np.searchsorted(np.cumsum(var) / var.sum(), self.var_explained) + 1)
        self.P, self.lam = vt[: self.k].T, var[: self.k]
        t2, spe = self.stats(X)
        self.t2_lim, self.spe_lim = np.percentile(t2, self.pct), np.percentile(spe, self.pct)
        return self

    def stats(self, X: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
        Z = (X - self.mu) / self.sd
        T = Z @ self.P
        t2 = (T**2 / self.lam).sum(1)
        spe = ((Z - T @ self.P.T) ** 2).sum(1)
        return t2, spe

    def flags(self, X: np.ndarray, persist: tuple[int, int] = (5, 10)) -> np.ndarray:
        """Raw exceedances, then an alarm only if m of the last n seconds exceeded."""
        t2, spe = self.stats(X)
        raw = ((t2 > self.t2_lim) | (spe > self.spe_lim)).astype(int)
        m, n = persist
        c = np.convolve(raw, np.ones(n, dtype=int))[: len(raw)]
        return c >= m


def rolling_mean(X: np.ndarray, w: int) -> np.ndarray:
    """Trailing mean over w samples (shorter at the start), column-wise."""
    c = np.cumsum(np.vstack([np.zeros((1, X.shape[1])), X]), axis=0)
    idx = np.arange(1, len(X) + 1)
    lo = np.maximum(idx - w, 0)
    return (c[idx] - c[lo]) / (idx - lo)[:, None]


class ResidualMonitor:
    """Operating-point-aware monitor. The plant's response (pressures, levels, valve
    outputs, separator flows) is predicted from the commanded inflows with ridge
    regression on quadratic features; alarms fire on the standardized residuals.
    A plain PCA model treats a new flow setpoint as an anomaly; this one does not."""

    def __init__(self, smooth_s: int = 30, ridge: float = 1e-3, pct: float = 99.0):
        self.smooth_s, self.ridge, self.pct = smooth_s, ridge, pct

    def _features(self, U: np.ndarray) -> np.ndarray:
        Us = (rolling_mean(U, self.smooth_s) - self.u_mu) / self.u_sd
        cols = [np.ones(len(Us))] + [Us[:, i] for i in range(Us.shape[1])]
        cols += [Us[:, i] * Us[:, j] for i in range(Us.shape[1]) for j in range(i, Us.shape[1])]
        return np.column_stack(cols)

    def fit(self, U: np.ndarray, Y: np.ndarray) -> "ResidualMonitor":
        self.u_mu, self.u_sd = U.mean(0), U.std(0)
        self.u_sd[self.u_sd < 1e-9] = 1.0
        F = self._features(U)
        A = F.T @ F + self.ridge * len(F) * np.eye(F.shape[1])
        self.B = np.linalg.solve(A, F.T @ Y)
        R = Y - F @ self.B
        self.r_sd = R.std(0)
        self.r_sd[self.r_sd < 1e-9] = 1.0
        self.lim = np.percentile(self.stat(U, Y), self.pct)
        return self

    def stat(self, U: np.ndarray, Y: np.ndarray) -> np.ndarray:
        R = (Y - self._features(U) @ self.B) / self.r_sd
        return (R**2).mean(1)

    def flags(self, U: np.ndarray, Y: np.ndarray, persist: tuple[int, int] = (5, 10)) -> np.ndarray:
        raw = (self.stat(U, Y) > self.lim).astype(int)
        m, n = persist
        return np.convolve(raw, np.ones(n, dtype=int))[: len(raw)] >= m


def flatlined(X: np.ndarray, rel_tol: float = 1e-3) -> np.ndarray:
    """Columns whose spread over the whole block is ~zero relative to their level:
    a sensor stuck at one value for hours is a data-quality fault, not 'very stable'."""
    spread = np.nanmax(X, 0) - np.nanmin(X, 0)
    level = np.maximum(np.nanmax(np.abs(X), 0), 1e-6)
    return spread <= rel_tol * level
