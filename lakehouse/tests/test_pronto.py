"""Tests on real PRONTO rows (CC BY 4.0, see lakehouse/make_pronto_excerpt.py for provenance)."""
import csv
import json
from pathlib import Path

import numpy as np

from labtwin_lake.consumer import Consumer
from labtwin_lake.pronto import CONTRACT, MSPC, ResidualMonitor, read_day_with_schema, rolling_mean, to_events
from labtwin_lake.query import connect

DATA = Path(__file__).parent / "data" / "pronto"


def column(path, tag):
    rows = list(csv.reader(open(path, encoding="latin-1")))
    i = [t.strip() for t in rows[1]].index(tag)
    return np.array([float(r[i]) for r in rows[3:]])


def test_columns_are_matched_by_tag_not_by_repeated_label():
    # In this export the label 'Water In1' belongs to both the FT102 meter and the PIC102 setpoint.
    path = DATA / "0626_excerpt.csv"
    labels = [n.strip() for n in list(csv.reader(open(path, encoding="latin-1")))[2]]
    assert labels.count("Water In1") >= 2
    _, cols, _ = read_day_with_schema(path)
    assert np.array_equal(cols["water_in_1"], column(path, "FT102/OUT.CV"))


def test_schema_drift_is_reported():
    _, cols, schema = read_day_with_schema(DATA / "0626_excerpt.csv")
    assert schema["missing"] == ["water_tank_level"] and "water_tank_level" not in cols
    assert schema["columns"] > 40 and "PT419/DP.CV" in schema["unmapped_tags"]
    _, _, old = read_day_with_schema(DATA / "0907_excerpt.csv")
    assert old["missing"] == [] and old["duplicated"] == []


def test_real_negative_flow_readings_are_quarantined(tmp_path):
    log = tmp_path / "pronto.jsonl.gz"
    n = to_events({"0907": DATA / "0907_excerpt.csv"}, log)
    assert n == 240 * 19
    Consumer(tmp_path / "lake", contract=CONTRACT).consume(log)
    acc = json.loads((tmp_path / "lake" / "_state" / "checkpoint.json").read_text())["accounting"]
    assert acc["rig.telemetry:in"] == n
    assert acc["rig.telemetry:silver"] + acc["rig.telemetry:quarantined"] == n
    assert acc["rig.telemetry:quarantined"] == 3
    con = connect(tmp_path / "lake")
    reasons = [r[0] for r in con.execute("SELECT reason FROM quarantine").fetchall()]
    assert len(reasons) == 3 and all(r.startswith("top_sep_liq_flow=-") for r in reasons)
    assert con.execute("SELECT count(*) FROM telemetry WHERE channel = 'top_sep_liq_flow' AND value < -0.05").fetchone()[0] == 0


def test_residual_monitor_ignores_setpoint_moves_but_catches_a_broken_response():
    rng = np.random.default_rng(0)
    u = np.repeat(rng.uniform(20, 200, 40), 300)[:, None]           # 40 setpoints, 5 min each
    lag = rolling_mean(u, 30)[:, 0]                                  # the plant answers with a lag
    y = np.column_stack([0.01 * lag + 0.2, 1e-4 * lag ** 2]) + rng.normal(0, 0.02, (len(u), 2))
    rm = ResidualMonitor().fit(u[:6000], y[:6000])
    assert rm.flags(u[6000:], y[6000:]).mean() < 0.05                # unseen setpoints: quiet
    y_bad = y[6000:].copy()
    y_bad[:, 0] += 0.3                                               # the response drifts away from physics
    assert rm.flags(u[6000:], y_bad).mean() > 0.9
    pca = MSPC().fit(np.hstack([u, y])[:3000])                       # plain PCA sees new setpoints as faults
    assert pca.flags(np.hstack([u, y])[6000:]).mean() > rm.flags(u[6000:], y[6000:]).mean()
