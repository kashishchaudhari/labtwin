"""Physical safety envelope, enforced before a job enters the queue.

Same contract (contracts/safety.json, contracts/reagents.json) and the same rules as
src/safety/envelope.js, which the planner and the rig interlock use. A test runs both
on hundreds of random jobs and requires identical verdicts.
"""
from __future__ import annotations

import json
import math
from pathlib import Path

CONTRACTS = Path(__file__).resolve().parents[2] / "contracts"
SAFETY = json.loads((CONTRACTS / "safety.json").read_text())
REAGENTS = json.loads((CONTRACTS / "reagents.json").read_text())
STANDARD_REAGENTS = {"A": "acetic_acid", "B": "ethanol", "C": "hcl_ethanol_1p25M"}
FEEDS = ("A", "B", "C")


def vapor_pressure_bar(T: float) -> float:
    a = SAFETY["boiling"]["antoine"]
    return 10 ** (a["A"] - a["B"] / (a["C"] + T)) * 1.01325 / 760


def flows_for(cond: dict, reagents: dict = STANDARD_REAGENTS) -> dict:
    r = REAGENTS["reagents"]
    a, b, c = r[reagents["A"]]["conc_M"]["AcOH"], r[reagents["B"]]["conc_M"]["EtOH"], r[reagents["C"]]["conc_M"]
    Q = SAFETY["rig"]["reactor_volume_mL"] / cond["tau"]
    qc_per = (cond["cat"] / 100) * a / c["HCl"]
    qb_per = max((cond["ratio"] * a - c["EtOH"] * qc_per) / b, 0)
    qa = Q / (1 + qb_per + qc_per)
    return {"qA": qa, "qB": qb_per * qa, "qC": qc_per * qa, "Q": Q}


def pressure_drop_bar(Q_mL_min: float) -> float:
    rig = SAFETY["rig"]
    mu = SAFETY["pressure_drop"]["viscosity_mPa_s"] * 1e-3
    r = rig["coil_inner_diameter_mm"] / 2 * 1e-3
    L = rig["reactor_volume_mL"] * 1e-6 / (math.pi * r * r)
    Q = Q_mL_min * 1e-6 / 60
    return 8 * mu * L * Q / (math.pi * r**4) / 1e5


def _num(x) -> bool:
    return isinstance(x, (int, float)) and not isinstance(x, bool) and math.isfinite(x)


def _fmt(x) -> str:
    """JavaScript's String(number), so messages match the JS validator."""
    return str(int(x)) if float(x).is_integer() else repr(float(x))


def validate_job(conditions: dict, reagents: dict | None = None) -> dict:
    reagents = reagents or STANDARD_REAGENTS
    out, derived = [], {}

    def v(code, field, message, limit, value):
        out.append({"code": code, "field": field, "message": message, "limit": limit, "value": value})

    lim = SAFETY["limits"]
    for k, key, code, unit in (("T", "T_C", "T_RANGE", "degC"), ("tau", "tau_min", "TAU_RANGE", "min"),
                               ("ratio", "ratio", "RATIO_RANGE", ""), ("cat", "cat_mol_pct", "CAT_RANGE", "mol%")):
        x = conditions.get(k)
        lo, hi = lim[key]
        if not _num(x):
            v("SCHEMA", f"conditions.{k}", f"{k} must be a finite number", [lo, hi], x)
        elif x < lo or x > hi:
            v(code, f"conditions.{k}", " ".join(f"{k} = {_fmt(x)} {unit} is outside {_fmt(lo)}-{_fmt(hi)} {unit}".split()), [lo, hi], x)

    known = {}
    for f in FEEDS:
        r = REAGENTS["reagents"].get(reagents.get(f))
        if r is None:
            v("REAGENT_UNKNOWN", f"reagents.{f}", f"unknown reagent {json.dumps(reagents.get(f))}", list(REAGENTS["reagents"]), reagents.get(f))
        else:
            known[f] = r
    feeds = list(known.items())
    for i in range(len(feeds)):
        for j in range(i + 1, len(feeds)):
            (fa, ra), (fb, rb) = feeds[i], feeds[j]
            for rule in REAGENTS["incompatible_pairs"]:
                def hit(x, y):
                    return any(c in x["classes"] for c in rule["a"]) and any(c in y["classes"] for c in rule["b"])
                if hit(ra, rb) or hit(rb, ra):
                    v("REAGENT_PAIR", f"reagents.{fa},reagents.{fb}", f"{ra['name']} + {rb['name']}: {rule['hazard']}", rule["id"], [reagents[fa], reagents[fb]])
    for f, r in feeds:
        bad = [m for m in r["incompatible_materials"] if m in SAFETY["rig"]["wetted_materials"]]
        if bad:
            v("MATERIAL", f"reagents.{f}", f"{r['name']} attacks wetted {', '.join(bad)}", SAFETY["rig"]["wetted_materials"], reagents[f])
    model = next((name for name, m in SAFETY["process_models"].items() if all(reagents.get(f) in m["feeds"][f] for f in FEEDS)), None)
    if model is None and len(feeds) == 3:
        v("NO_MODEL", "reagents", "no validated process model for this reagent set", list(SAFETY["process_models"]), [reagents[f] for f in FEEDS])

    numeric = all(_num(conditions.get(k)) for k in ("T", "tau", "ratio", "cat")) and conditions["tau"] > 0
    if numeric and model:
        fl = flows_for(conditions, reagents)
        pmin, pmax = SAFETY["rig"]["pump_flow_mL_min"]
        derived["flows_mL_min"] = {"A": fl["qA"], "B": fl["qB"], "C": fl["qC"], "total": fl["Q"]}
        for ch, q in (("A", fl["qA"]), ("B", fl["qB"]), ("C", fl["qC"])):
            if conditions["cat"] == 0 and ch == "C" and q == 0:
                continue
            if q < pmin or q > pmax:
                v("PUMP_FLOW", f"flows.{ch}", f"pump {ch} would need {q:.3f} mL/min; it can deliver {_fmt(pmin)}-{_fmt(pmax)}", [pmin, pmax], q)
        p = SAFETY["rig"]["back_pressure_regulator_bar_g"] + pressure_drop_bar(fl["Q"])
        derived["predicted_pressure_bar_g"] = p
        if p > SAFETY["rig"]["rated_pressure_bar_g"]:
            v("PRESSURE", "flows", f"predicted {p:.2f} bar(g) exceeds the rated {_fmt(SAFETY['rig']['rated_pressure_bar_g'])} bar(g)", SAFETY["rig"]["rated_pressure_bar_g"], p)
    if _num(conditions.get("T")):
        pv = vapor_pressure_bar(conditions["T"])
        p_abs = SAFETY["rig"]["back_pressure_regulator_bar_g"] + SAFETY["rig"]["atmospheric_bar"]
        frac = SAFETY["boiling"]["max_fraction_of_system_pressure"]
        max_pv = frac * p_abs
        derived["vapor_pressure_bar"] = pv
        derived["boiling_margin"] = 1 - pv / max_pv
        if pv > max_pv:
            v("BOILING", "conditions.T", f"{SAFETY['boiling']['component']} vapor pressure {pv:.2f} bar at {_fmt(conditions['T'])} degC exceeds "
              f"{max_pv:.2f} bar ({_fmt(frac * 100)}% of system pressure): the stream would boil", max_pv, pv)
    return {"ok": not out, "violations": out, "derived": derived, "envelope_version": SAFETY["version"]}
