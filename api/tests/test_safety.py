"""The safety envelope: rules, and agreement between the Python (API) and JavaScript
(planner, rig interlock) implementations of the same contract."""
import sys as _sys
from pathlib import Path as _Path

ROOT = _Path(__file__).resolve().parents[2]
for _p in (ROOT / "api", ROOT / "lakehouse"):
    if str(_p) not in _sys.path:
        _sys.path.insert(0, str(_p))

import json
import random
import subprocess

from labtwin_api.safety import REAGENTS, validate_job

STD = {"A": "acetic_acid", "B": "ethanol", "C": "hcl_ethanol_1p25M"}


def codes(res):
    return sorted({v["code"] for v in res["violations"]})


def test_the_standard_first_run_is_safe():
    r = validate_job({"T": 60, "tau": 10, "ratio": 2, "cat": 2}, STD)
    assert r["ok"] and 6.8 < r["derived"]["predicted_pressure_bar_g"] < 7.0
    assert r["derived"]["boiling_margin"] > 0.9


def test_each_physical_limit_is_enforced():
    assert codes(validate_job({"T": 150, "tau": 10, "ratio": 2, "cat": 2})) == ["BOILING", "T_RANGE"]
    assert codes(validate_job({"T": 60, "tau": 0.5, "ratio": 2, "cat": 2})) == ["PUMP_FLOW", "TAU_RANGE"]
    assert codes(validate_job({"T": 60, "tau": 10, "ratio": 2, "cat": 12})) == ["CAT_RANGE"]
    assert codes(validate_job({"T": 60, "tau": 60, "ratio": 10, "cat": 0.5})) == ["PUMP_FLOW"]   # catalyst pump below its minimum
    assert codes(validate_job({"T": "hot", "tau": 10, "ratio": 2, "cat": 2})) == ["SCHEMA"]


def test_boiling_limit_sits_between_120_and_140_degC():
    assert validate_job({"T": 130, "tau": 10, "ratio": 2, "cat": 2})["ok"]
    assert "BOILING" in codes(validate_job({"T": 140, "tau": 10, "ratio": 2, "cat": 2}))


def test_reagent_compatibility_and_materials():
    bleach = validate_job({"T": 25, "tau": 10, "ratio": 2, "cat": 2}, {**STD, "B": "sodium_hypochlorite"})
    assert "acid_hypochlorite" in {v["limit"] for v in bleach["violations"] if v["code"] == "REAGENT_PAIR"}
    sulfuric = validate_job({"T": 25, "tau": 10, "ratio": 2, "cat": 2}, {**STD, "C": "sulfuric_acid_conc"})
    assert {"MATERIAL", "NO_MODEL", "REAGENT_PAIR"} <= set(codes(sulfuric))       # attacks PEEK; oxidizer + ethanol
    methanol = validate_job({"T": 25, "tau": 10, "ratio": 2, "cat": 2}, {**STD, "B": "methanol"})
    assert codes(methanol) == ["NO_MODEL"]                                          # compatible, but the twin can't model it
    assert codes(validate_job({"T": 25, "tau": 10, "ratio": 2, "cat": 2}, {**STD, "A": "unobtainium"})) == ["REAGENT_UNKNOWN"]


def test_the_optimizers_search_box_lies_inside_the_envelope():
    # every corner and a grid of the planner's BOUNDS (src/twin/chemistry.js) must be safe,
    # except pump-limit corners that the optimizers already filter out with flowsFeasible
    import itertools
    grid = itertools.product([30, 75, 120], [2, 10, 30], [1, 3, 5], [0.5, 2.5, 5])
    for T, tau, ratio, cat in grid:
        res = validate_job({"T": T, "tau": tau, "ratio": ratio, "cat": cat})
        assert set(codes(res)) <= {"PUMP_FLOW"}, (T, tau, ratio, cat, res["violations"])


def test_python_and_javascript_validators_agree():
    rng = random.Random(1)
    names = list(REAGENTS["reagents"]) + ["unobtainium"]
    jobs = []
    for i in range(600):
        cond = {"T": rng.uniform(0, 170), "tau": rng.uniform(0.2, 80), "ratio": rng.uniform(0, 12), "cat": rng.uniform(-1, 12)}
        if i % 5 == 0:
            cond = {"T": rng.uniform(25, 125), "tau": rng.uniform(2, 30), "ratio": rng.uniform(1, 5), "cat": rng.uniform(0.5, 5)}
        rg = STD if rng.random() < 0.6 else {f: rng.choice(names) for f in "ABC"}
        jobs.append({"conditions": cond, "reagents": rg})
    out = subprocess.run(["node", str(ROOT / "scripts" / "validate_jobs.mjs")], input="\n".join(map(json.dumps, jobs)),
                         capture_output=True, text=True, check=True).stdout.splitlines()
    assert len(out) == len(jobs)
    safe = 0
    for job, line in zip(jobs, out):
        js, py = json.loads(line), validate_job(job["conditions"], job["reagents"])
        assert js["ok"] == py["ok"]
        assert [(v["code"], v["field"], v["message"]) for v in js["violations"]] == [(v["code"], v["field"], v["message"]) for v in py["violations"]]
        safe += py["ok"]
    assert 50 < safe < 550   # both verdicts exercised
