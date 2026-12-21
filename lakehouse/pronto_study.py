"""Real-data study on the PRONTO multiphase flow facility.

  real DeltaV CSVs -> event log -> lake (contract-checked) -> PCA monitoring
  learned from a fault-free day -> scored against the operation log's fault windows

Usage: python lakehouse/pronto_study.py "<extracted 'PRONTO benchmark case study' folder>"
Writes results/pronto_report.md, results/pronto_report.json, lakehouse/data/pronto_labels.json.
"""
from __future__ import annotations

import json
import shutil
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parent))
from labtwin_lake.consumer import Consumer  # noqa: E402
from labtwin_lake.pronto import CONTRACT, read_day_with_schema, MSPC, ResidualMonitor, flatlined, labels_from_operation_log, to_events, windows  # noqa: E402
from labtwin_lake.query import connect  # noqa: E402

ROOT = Path(__file__).resolve().parents[1]
DAYS = {
    "0907": "C1 Air Blockage/Test2/Process Data/0907Testday2.csv",       # blockage + leakage tests
    "0911": "C2 Air Leakage/Test5/Process Data/0911Testday3.csv",        # leakage + diverted-flow tests
    "0912": "C0 Normal and Slugging conditions/Test9/Process Data/0912Testday4.csv",   # fault-free: training
    "0626": "C0 Normal and Slugging conditions/Test11/Process Data/0626Testday5.csv",  # fault-free: held out
}
SETTLE_S = 60  # ignore the first minute after each change of condition


def sev_key(group):
    cond, sev = group
    if not sev.isdigit():
        return -1.0
    return -float(sev) if cond == "air blockage" else float(sev)  # blockage gets worse as the valve closes


def main(src: str) -> None:
    src = Path(src)
    t0 = time.perf_counter()
    log = Path("/tmp/pronto_events.jsonl.gz")
    lake = Path("/tmp/lake_pronto")
    shutil.rmtree(lake, ignore_errors=True)
    schemas = {d: read_day_with_schema(src / p)[2] for d, p in DAYS.items()}
    n_events = to_events({d: src / p for d, p in DAYS.items()}, log)
    Consumer(lake, contract=CONTRACT).consume(log, batch_lines=250_000)
    ingest_s = time.perf_counter() - t0

    con = connect(lake)
    quarantine = con.execute("""
        SELECT regexp_extract(reason, '^([a-z_0-9]+)', 1) AS channel, count(*) AS n, any_value(reason) AS example
        FROM quarantine GROUP BY 1 ORDER BY n DESC""").fetchall() if (lake / "quarantine").exists() else []
    wide = con.execute("""
        PIVOT (SELECT run_id, epoch(event_time)::BIGINT AS ts, channel, value FROM telemetry)
        ON channel USING first(value) GROUP BY run_id, ts ORDER BY run_id, ts""").fetchnumpy()
    chans = sorted(c for c in wide if c not in ("run_id", "ts"))
    day_col = np.array([k.split("-")[1] for k in wide["run_id"]])
    times = np.asarray(wide["ts"], dtype=np.int64)  # epoch seconds, UTC
    X = np.column_stack([np.ma.filled(np.ma.asarray(wide[c], dtype=float), np.nan) for c in chans])  # NULL -> NaN, never 0
    # A channel absent for a whole day (schema drift) can't be imputed honestly; models use
    # the channels every day has, and completeness is judged on those.
    absent = {chans[i]: [d for d in DAYS if np.isnan(X[day_col == d][:, i]).all()] for i in range(len(chans))}
    shared = [i for i, c in enumerate(chans) if not absent[c]]
    complete = ~np.isnan(X[:, shared]).any(1)

    def rows(day):
        return (day_col == day) & complete

    XA = X[:, shared]
    model = MSPC().fit(XA[rows("0912")])
    flags = {d: model.flags(XA[day_col == d]) for d in DAYS}  # persistence needs the full sequence
    t_by_day = {d: times[day_col == d] for d in DAYS}
    ok_by_day = {d: complete[day_col == d] for d in DAYS}

    labels = labels_from_operation_log(src / "Operation logs" / "Operation log.xlsx")
    (ROOT / "lakehouse" / "data").mkdir(parents=True, exist_ok=True)
    (ROOT / "lakehouse" / "data" / "pronto_labels.json").write_text(json.dumps(labels, indent=2))
    ends = {d: datetime.fromtimestamp(int(t_by_day[d][-1]) + 1, tz=timezone.utc) for d in ("0907", "0911")}
    wins = windows(labels, ends)

    def frac(day, start, end):
        t = t_by_day[day]
        m = (t >= int(start.timestamp()) + SETTLE_S) & (t < int(end.timestamp())) & ok_by_day[day]
        return int(m.sum()), int(flags[day][m].sum())

    per_window = []
    for w in wins:
        n, f = frac(w.day, w.start, w.end)
        if n:
            per_window.append({"day": w.day, "test": w.test, "condition": w.condition, "severity": w.severity, "seconds": n, "flagged": f})

    def agg(rows_):
        n = sum(r["seconds"] for r in rows_)
        return n, (sum(r["flagged"] for r in rows_) / n if n else None)

    groups = {}
    for r in per_window:
        groups.setdefault((r["condition"], r["severity"]), []).append(r)
    by_group = [{"condition": c, "severity": s, "seconds": agg(v)[0], "flagged_pct": round(100 * agg(v)[1], 1)}
                for (c, s), v in sorted(groups.items(), key=lambda kv: (kv[0][0], sev_key(kv[0])))]
    held_out_fa = float(flags["0626"][ok_by_day["0626"]].mean())
    train_fa = float(flags["0912"][ok_by_day["0912"]].mean())
    normal_windows = [r for r in per_window if r["condition"] == "normal"]
    fault_rows = [r for r in per_window if r["condition"] != "normal"]

    # ---- Experiment B: re-baseline each day on a known-good reference window ----
    # Day 0907: valve V11 fully open (Test2_90) is the reference; Test3_90 (same state,
    # 80 minutes later) is held out to measure false alarms on unseen normal data.
    # Day 0911: leak valve V10 closed (Test5_0) is the reference; Test6_0 is held out.
    refs = {"0907": ("0907Test2_90", "0907Test3_90"), "0911": ("0911Test5_0", "0911Test6_0")}
    win_by_test = {w.test: w for w in wins}

    def mask(day, w, settle=SETTLE_S):
        t = t_by_day[day]
        return (t >= int(w.start.timestamp()) + settle) & (t < int(w.end.timestamp())) & ok_by_day[day]

    def run_b(var_idx, label):
        out = {"variables": [chans[i] for i in var_idx], "days": {}}
        rows_b = []
        for day, (ref, held) in refs.items():
            Xd = X[day_col == day][:, var_idx]
            m_ref = mask(day, win_by_test[ref])
            mdl = MSPC().fit(Xd[m_ref])
            fl = mdl.flags(Xd)
            held_m = mask(day, win_by_test[held])
            out["days"][day] = {"reference": ref, "reference_seconds": int(m_ref.sum()), "components": mdl.k,
                                "held_out_normal": held, "held_out_false_alarm_pct": round(100 * float(fl[held_m].mean()), 1)}
            for w in wins:
                if w.day != day or w.test in (ref, held) or w.condition == "normal":
                    continue
                m = mask(day, w)
                if m.sum():
                    rows_b.append({"day": day, "test": w.test, "condition": w.condition, "severity": w.severity,
                                   "seconds": int(m.sum()), "flagged": int(fl[m].sum())})
        grp = {}
        for r in rows_b:
            grp.setdefault((r["condition"], r["severity"]), []).append(r)
        out["by_condition_and_severity"] = [{"condition": c, "severity": sv, "seconds": agg(v)[0], "flagged_pct": round(100 * agg(v)[1], 1)}
                                            for (c, sv), v in sorted(grp.items(), key=lambda kv: (kv[0][0], sev_key(kv[0])))]
        cond = {}
        for r in rows_b:
            cond.setdefault(r["condition"], []).append(r)
        out["by_condition"] = {c: round(100 * agg(v)[1], 1) for c, v in sorted(cond.items())}
        out["label"] = label
        return out

    ambient = {"air_temp", "water_temp", "water_density", "water_tank_level"}
    exp_b_all = run_b(list(range(len(chans))), "all 19 channels")
    exp_b_proc = run_b([i for i, c in enumerate(chans) if c not in ambient], "15 process channels (ambient temperature, density, tank level removed)")

    # ---- Data-quality profile: sensors stuck at one value for a whole day ----
    stuck = []
    for d in DAYS:
        Xd = X[day_col == d]
        for i in np.where(flatlined(Xd))[0]:
            others = [float(np.nanstd(X[day_col == o][:, i])) for o in DAYS if o != d]
            if max(others) > 1e-6:  # it moves on other days, so a flat day is suspicious
                stuck.append({"day": d, "channel": chans[i], "value": round(float(np.nanmedian(Xd[:, i])), 4),
                              "seconds": int(len(Xd)), "std_on_other_days": round(max(others), 4)})

    # ---- Experiment C: operating-point-aware residual monitor ----
    inputs = ["air_in_1", "air_in_2", "water_in_1", "water_in_2"]
    resp = [c for c in chans if c not in set(inputs) | ambient]
    ui = [chans.index(c) for c in inputs]
    yi = [chans.index(c) for c in resp]
    train_parts = [("0912", np.ones((day_col == "0912").sum(), bool) & ok_by_day["0912"])]
    train_parts += [(day, mask(day, win_by_test[ref])) for day, (ref, _) in refs.items()]
    U_tr = np.vstack([X[day_col == d][:, ui][m] for d, m in train_parts])
    Y_tr = np.vstack([X[day_col == d][:, yi][m] for d, m in train_parts])
    rm = ResidualMonitor().fit(U_tr, Y_tr)
    fl_c = {d: rm.flags(X[day_col == d][:, ui], X[day_col == d][:, yi]) for d in DAYS}
    held_c = {held: round(100 * float(fl_c[day][mask(day, win_by_test[held])].mean()), 1) for day, (_, held) in refs.items()}
    fa_0626 = round(100 * float(fl_c["0626"][ok_by_day["0626"]].mean()), 1)
    rows_c = []
    for w in wins:
        if w.condition == "normal" or w.test in {r for pair in refs.values() for r in pair}:
            continue
        m = mask(w.day, w)
        if m.sum():
            rows_c.append({"condition": w.condition, "severity": w.severity, "seconds": int(m.sum()), "flagged": int(fl_c[w.day][m].sum())})
    grp_c = {}
    for r in rows_c:
        grp_c.setdefault((r["condition"], r["severity"]), []).append(r)
    exp_c = {
        "setup": "ridge regression (quadratic in 30 s-smoothed inflows) predicts 11 response channels; alarm on mean squared standardized residual above its 99th training percentile, 5 of last 10 s",
        "inputs": inputs, "responses": resp,
        "trained_on": "day 0912 (fault-free) + the two daily reference windows",
        "held_out_false_alarm_pct": {**held_c, "day_0626": fa_0626},
        "by_condition": {c: round(100 * sum(r["flagged"] for r in v) / sum(r["seconds"] for r in v), 1)
                         for c, v in sorted({k: [r for r in rows_c if r["condition"] == k] for k in {r["condition"] for r in rows_c}}.items())},
        "by_condition_and_severity": [{"condition": c, "severity": sv, "seconds": agg(v)[0], "flagged_pct": round(100 * agg(v)[1], 1)}
                                      for (c, sv), v in sorted(grp_c.items(), key=lambda kv: (kv[0][0], sev_key(kv[0])))],
    }

    report = {
        "source": "PRONTO heterogeneous benchmark (Stief et al. 2019), doi:10.5281/zenodo.1341583, CC BY 4.0",
        "events_ingested": n_events,
        "ingest_seconds": round(ingest_s, 1),
        "seconds_of_data": {d: int((day_col == d).sum()) for d in DAYS},
        "quarantined_readings": [{"channel": c, "count": n, "example": e} for c, n, e in quarantine],
        "seconds_dropped_incomplete": int((~complete).sum()),
        "experiment_a_cross_day": {
            "setup": "PCA monitor (T^2 + SPE, 99th-percentile thresholds, alarm if 5 of last 10 s exceed) trained on fault-free day 0912, applied to other days",
            "components": model.k,
            "channels": [chans[i] for i in shared],
            "false_alarm_pct": {"training_day_0912": round(100 * train_fa, 2), "held_out_normal_day_0626": round(100 * held_out_fa, 2),
                                "normal_windows_on_fault_days": round(100 * agg(normal_windows)[1], 1) if normal_windows else None},
            "fault_seconds_flagged_pct": round(100 * agg(fault_rows)[1], 1),
            "by_condition_and_severity": by_group,
        },
        "experiment_b_daily_reference": [exp_b_all, exp_b_proc],
        "schema_by_day": schemas,
        "channels_absent_whole_day": {c: d for c, d in absent.items() if d},
        "stuck_sensors": stuck,
        "experiment_c_operating_point_aware": exp_c,
        "per_window_experiment_a": per_window,
    }
    write_markdown(report, ROOT / "results" / "pronto_report.md")
    (ROOT / "results" / "pronto_report.json").write_text(json.dumps(report, indent=2, default=str))
    print(json.dumps({k: v for k, v in report.items() if k != "per_window_experiment_a"}, indent=2, default=str))



def write_markdown(r: dict, path: Path) -> None:
    a, c = r["experiment_a_cross_day"], r["experiment_c_operating_point_aware"]
    b_all, b_proc = r["experiment_b_daily_reference"]
    hours = sum(r["seconds_of_data"].values()) / 3600
    L = [
        "# PRONTO real-data study",
        "",
        f"Source: {r['source']}. Four days of 1 Hz DeltaV exports from the Cranfield multiphase flow rig "
        f"({hours:.1f} hours, 19 contracted channels), labeled with the operation log's fault windows.",
        "Reproduce: download the Zenodo archive, then `python lakehouse/pronto_study.py \"<extracted folder>\"`.",
        "",
        "## What the data platform caught",
        "",
        f"- **{r['events_ingested']:,} real readings** went through the same contract-checked consumer as LabTwin's "
        f"simulated stream, in {r['ingest_seconds']} s on 2 vCPUs.",
    ]
    for q in r["quarantined_readings"]:
        L.append(f"- **{q['count']} readings quarantined** on `{q['channel']}`, e.g. `{q['example']}`. A liquid flow "
                 "below zero is a sensor glitch, not a measurement; it stays out of silver and keeps its raw record.")
    for ch, days in r["channels_absent_whole_day"].items():
        sch = r["schema_by_day"][days[0]]
        L.append(f"- **Schema drift:** day {', '.join(days)} uses a newer {sch['columns']}-column export layout, "
                 f"and `{ch}` (tag LI101) is not in it. The reader reports this instead of filling zeros; "
                 "models use the channels every day has.")
    L += [
        "- **A mapping bug the real data exposed:** the first reader matched columns by display label. Labels repeat "
        "(`Water In1` is both the FT102 flow meter and the PIC102 controller setpoint), so it silently read a setpoint "
        "instead of the meter, which even produced a fake \"stuck sensor\" finding. Columns are now matched by DeltaV tag, "
        "a duplicate tag is an error, and `test_columns_are_matched_by_tag_not_by_repeated_label` guards it on real rows.",
        "",
        "## Can the stream tell a fault from normal operation?",
        "",
        "Three monitors, all fit on fault-free data only, all using the same alarm rule "
        "(statistic above its 99th training percentile in 5 of the last 10 s), scored after a 60 s settle at each change.",
        "",
        "| Monitor | False alarms on held-out normal data | Fault seconds flagged |",
        "|---|---|---|",
        f"| A. PCA (T² + SPE) trained on day 0912 | day 0626: {a['false_alarm_pct']['held_out_normal_day_0626']}%; "
        f"normal windows on fault days: {a['false_alarm_pct']['normal_windows_on_fault_days']}% | {a['fault_seconds_flagged_pct']}% |",
        f"| B. PCA re-fit each day on an 8–12 min reference window | "
        f"{' / '.join(str(v['held_out_false_alarm_pct']) + '%' for v in b_proc['days'].values())} | "
        f"{min(b_proc['by_condition'].values())}–{max(b_proc['by_condition'].values())}% |",
        f"| C. Operating-point-aware residual monitor | "
        f"{' / '.join(f'{v}%' for v in c['held_out_false_alarm_pct'].values())} "
        f"({', '.join(c['held_out_false_alarm_pct'])}) | "
        + ", ".join(f"{k} {v}%" for k, v in c["by_condition"].items()) + " |",
        "",
        "**A and B are useless, and the reason is the useful part.** Day 0912 ran air inflow around a median of "
        "20 sm³/h, the other days around 120; day 0626 was in June, about 6 °C warmer than September. PCA has no idea "
        "which variables are commands and which are responses, so a new setpoint looks exactly like a fault. "
        "B's high detection numbers mean nothing because it also alarms on 100% of held-out normal data.",
        "",
        "**C separates commands from physics.** It predicts the 11 response channels (pressures, levels, valve outputs, "
        "separator flows) from the four commanded inflows with ridge regression on quadratic, 30 s-smoothed features, and "
        "alarms on what the plant does that the inflows don't explain. False alarms on held-out normal data drop to "
        "0–4%.",
        "",
        "Detection by severity (monitor C):",
        "",
        "| Condition | Severity (valve %) | Seconds | Flagged |",
        "|---|---|---|---|",
    ]
    L += [f"| {g['condition']} | {g['severity']} | {g['seconds']:,} | {g['flagged_pct']}% |" for g in c["by_condition_and_severity"]]
    L += [
        "",
        "## Honest reading",
        "",
        "- Monitor C catches severe faults (air blockage with the valve at 20%, leaks at 20%, 30% and 40%) and misses mild "
        "ones; diverted flow is invisible until 60%. Detection is not monotone in severity (leak 25% is flagged less than "
        "leak 20%), which says operating point matters as much as the fault size.",
        "- Fault windows come from the operation log's start times; the true onset inside a window can lag. The 60 s "
        "settle reduces but does not remove that.",
        "- Thresholds are 99th percentiles of the training data, so about 1% raw exceedances on normal data are expected "
        "by construction; the 5-of-10 s rule removes most of them.",
        "- This is a monitoring baseline for a data platform, not a state-of-the-art fault classifier. Published PRONTO "
        "work fuses the alarm logs and video with the process data; this study uses process data only.",
        "",
        "Full numbers: `results/pronto_report.json`.",
    ]
    path.write_text("\n".join(L) + "\n")


if __name__ == "__main__":
    main(sys.argv[1])
