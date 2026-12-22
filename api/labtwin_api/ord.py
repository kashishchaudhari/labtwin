"""Runs as Open Reaction Database-style records.

The layout follows ORD's Reaction message (identifiers, inputs, setup, conditions,
outcomes, provenance) with ORD's enum names where they exist. It is not validated
against the ORD protocol buffers; `schema` says so in every record.
"""
from __future__ import annotations

from .safety import REAGENTS, SAFETY

ROLES = {"A": ("REACTANT", "acetic acid"), "B": ("REACTANT", "ethanol"), "C": ("CATALYST", "hydrogen chloride")}
MEDIA = {"ir_sha256": ("IR", "chemical/x-jcamp-dx", "inline FTIR spectrum at steady state (JCAMP-DX)"),
         "gc_sha256": ("GC", "text/csv", "GC-FID chromatogram"),
         "peaks_sha256": ("GC", "application/json", "GC-FID peak table")}


def run_record(run: dict, lineage: dict, reagents: dict, base_url: str = "") -> dict:
    flows = {"A": run.get("q_a_ml_min"), "B": run.get("q_b_ml_min"), "C": run.get("q_c_ml_min")}
    inputs = {}
    for f in ("A", "B", "C"):
        r = REAGENTS["reagents"][reagents[f]]
        role, _ = ROLES[f]
        inputs[f"pump_{f}"] = {
            "components": [{"identifiers": [{"type": "NAME", "value": r["name"]}], "reaction_role": role,
                            "amount": {"concentration": [{"species": k, "value": v, "units": "MOLAR"} for k, v in r["conc_M"].items()]}}],
            "flow_rate": {"value": flows[f], "units": "MILLILITER_PER_MINUTE"},
            "addition_device": {"type": "PUMP", "details": "VICI M6"},
        }
    accepted = run["status"] == "accepted"
    analyses = {}
    for key, (kind, media, desc) in MEDIA.items():
        sha = run.get(key)
        if sha:
            analyses[key.replace("_sha256", "")] = {"type": kind, "details": desc,
                                                     "data": {"url": f"{base_url}/artifacts/{sha}", "sha256": sha, "media_type": media}}
    return {
        "schema": "labtwin/ord-style/v2",
        "schema_note": "Layout and enum names follow the Open Reaction Database Reaction message; not validated against the ORD protos.",
        "reaction_id": run["run_id"],
        "identifiers": [{"type": "NAME", "value": "Fischer esterification of acetic acid with ethanol (HCl catalyst), continuous flow"}],
        "inputs": inputs,
        "setup": {"vessel": {"type": "TUBE", "material": {"type": "PLASTIC", "details": SAFETY["rig"]["coil_material"]},
                             "volume": {"value": SAFETY["rig"]["reactor_volume_mL"], "units": "MILLILITER"}},
                  "is_automated": True, "environment": {"type": "FLOW"}},
        "conditions": {
            "temperature": {"setpoint": {"value": run.get("T_C"), "units": "CELSIUS"},
                            "measured_steady_state": {"value": run.get("t_block_c"), "units": "CELSIUS"}},
            "pressure": {"control": {"type": "BACK_PRESSURE_REGULATOR"},
                         "setpoint": {"value": SAFETY["rig"]["back_pressure_regulator_bar_g"], "units": "BAR"},
                         "measured_steady_state": {"value": run.get("p_bar"), "units": "BAR"}},
            "flow": {"residence_time": {"value": run.get("tau_min"), "units": "MINUTE"},
                     "ethanol_to_acid_molar_ratio": run.get("ratio"), "catalyst_mol_percent": run.get("cat_mol_pct")},
            "conditions_are_dynamic": False,
        },
        "outcomes": [{
            "reaction_time": {"value": run.get("tau_min"), "units": "MINUTE"},
            "conversion": {"value": run.get("conv_gc") * 100 if accepted and run.get("conv_gc") is not None else None, "units": "PERCENTAGE",
                           "species": "acetic acid", "analysis": "gc"},
            "products": [{"identifiers": [{"type": "NAME", "value": "ethyl acetate"}], "is_desired_product": True,
                          "production_rate": {"value": run.get("etoac_mmol_h"), "units": "MILLIMOLE_PER_HOUR"}},
                         {"identifiers": [{"type": "NAME", "value": "ethyl chloride"}], "is_desired_product": False,
                          "ratio_to_desired_product": run.get("etcl_ratio")}] if accepted else [],
            "analyses": analyses,
        }],
        "provenance": {
            "experimenter": {"name": run.get("optimizer"), "organization": "LabTwin autonomous loop"},
            "record_created": {"time": {"value": run.get("event_time")}},
            "record_status": run["status"],
            "quality": lineage.get("quality"),
            "decision": lineage.get("decision"),
            "lifecycle": lineage.get("lifecycle"),
            "calibration_id": run.get("calibration_id"),
            "safety_envelope_version": SAFETY["version"],
            "injected_fault": run.get("injected_fault"),
        },
    }
