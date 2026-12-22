// Physical safety envelope, shared by the planner and the rig interlock. The API
// enforces the same contract in Python (api/labtwin_api/safety.py); a test checks
// that the two agree on hundreds of random jobs.
import SAFETY from '../../contracts/safety.json' with { type: 'json' };
import REAGENTS from '../../contracts/reagents.json' with { type: 'json' };

export { SAFETY, REAGENTS };
export const STANDARD_REAGENTS = { A: 'acetic_acid', B: 'ethanol', C: 'hcl_ethanol_1p25M' };

export function vaporPressureBar(T) {
  const { A, B, C } = SAFETY.boiling.antoine;
  return (10 ** (A - B / (C + T)) * 1.01325) / 760; // mmHg -> bar
}

export function flowsFor({ tau, ratio, cat }, reagents = STANDARD_REAGENTS) {
  const a = REAGENTS.reagents[reagents.A].conc_M.AcOH;
  const b = REAGENTS.reagents[reagents.B].conc_M.EtOH;
  const c = REAGENTS.reagents[reagents.C].conc_M;
  const Q = SAFETY.rig.reactor_volume_mL / tau;
  const qCper = ((cat / 100) * a) / c.HCl;
  const qBper = Math.max((ratio * a - c.EtOH * qCper) / b, 0);
  const qA = Q / (1 + qBper + qCper);
  return { qA, qB: qBper * qA, qC: qCper * qA, Q };
}

export function pressureDropBar(Q_mL_min) {
  const mu = SAFETY.pressure_drop.viscosity_mPa_s * 1e-3;
  const r = (SAFETY.rig.coil_inner_diameter_mm / 2) * 1e-3;
  const L = (SAFETY.rig.reactor_volume_mL * 1e-6) / (Math.PI * r * r);
  const Q = (Q_mL_min * 1e-6) / 60;
  return (8 * mu * L * Q) / (Math.PI * r ** 4) / 1e5;
}

const v = (code, field, message, limit, value) => ({ code, field, message, limit, value });

/** -> { ok, violations: [{code, field, message, limit, value}], derived } */
export function validateJob({ conditions, reagents = STANDARD_REAGENTS }) {
  const out = [];
  const derived = {};
  const L = SAFETY.limits;
  const checks = [['T', 'T_C', 'T_RANGE', 'degC'], ['tau', 'tau_min', 'TAU_RANGE', 'min'], ['ratio', 'ratio', 'RATIO_RANGE', ''], ['cat', 'cat_mol_pct', 'CAT_RANGE', 'mol%']];
  for (const [k, lim, code, unit] of checks) {
    const x = conditions[k];
    const [lo, hi] = L[lim];
    if (typeof x !== 'number' || !Number.isFinite(x)) out.push(v('SCHEMA', `conditions.${k}`, `${k} must be a finite number`, [lo, hi], x ?? null));
    else if (x < lo || x > hi) out.push(v(code, `conditions.${k}`, `${k} = ${x} ${unit} is outside ${lo}-${hi} ${unit}`.replace(/ +/g, ' ').trim(), [lo, hi], x));
  }

  // reagents: known, compatible with each other and with the wetted materials
  const ids = ['A', 'B', 'C'].map((f) => reagents[f]);
  const known = {};
  for (const f of ['A', 'B', 'C']) {
    const r = REAGENTS.reagents[reagents[f]];
    if (!r) out.push(v('REAGENT_UNKNOWN', `reagents.${f}`, `unknown reagent ${JSON.stringify(reagents[f])}`, Object.keys(REAGENTS.reagents), reagents[f] ?? null));
    else known[f] = r;
  }
  const feeds = Object.entries(known);
  for (let i = 0; i < feeds.length; i++) {
    for (let j = i + 1; j < feeds.length; j++) {
      const [fa, ra] = feeds[i];
      const [fb, rb] = feeds[j];
      for (const rule of REAGENTS.incompatible_pairs) {
        const hit = (x, y) => rule.a.some((c) => x.classes.includes(c)) && rule.b.some((c) => y.classes.includes(c));
        if (hit(ra, rb) || hit(rb, ra)) {
          out.push(v('REAGENT_PAIR', `reagents.${fa},reagents.${fb}`, `${ra.name} + ${rb.name}: ${rule.hazard}`, rule.id, [reagents[fa], reagents[fb]]));
        }
      }
    }
  }
  for (const [f, r] of feeds) {
    const bad = r.incompatible_materials.filter((m) => SAFETY.rig.wetted_materials.includes(m));
    if (bad.length) out.push(v('MATERIAL', `reagents.${f}`, `${r.name} attacks wetted ${bad.join(', ')}`, SAFETY.rig.wetted_materials, reagents[f]));
  }
  const model = Object.entries(SAFETY.process_models).find(([, m]) => ['A', 'B', 'C'].every((f) => m.feeds[f].includes(reagents[f])));
  if (!model && feeds.length === 3) out.push(v('NO_MODEL', 'reagents', 'no validated process model for this reagent set', Object.keys(SAFETY.process_models), ids));

  // derived physical quantities, only when the inputs are usable
  const numeric = ['T', 'tau', 'ratio', 'cat'].every((k) => typeof conditions[k] === 'number' && Number.isFinite(conditions[k]) && conditions[k] > (k === 'tau' ? 0 : -Infinity));
  if (numeric && model) {
    const fl = flowsFor(conditions, reagents);
    const [pmin, pmax] = SAFETY.rig.pump_flow_mL_min;
    derived.flows_mL_min = { A: fl.qA, B: fl.qB, C: fl.qC, total: fl.Q };
    for (const [ch, q] of [['A', fl.qA], ['B', fl.qB], ['C', fl.qC]]) {
      if (conditions.cat === 0 && ch === 'C' && q === 0) continue; // catalyst pump switched off
      if (q < pmin || q > pmax) out.push(v('PUMP_FLOW', `flows.${ch}`, `pump ${ch} would need ${q.toFixed(3)} mL/min; it can deliver ${pmin}-${pmax}`, [pmin, pmax], q));
    }
    const p = SAFETY.rig.back_pressure_regulator_bar_g + pressureDropBar(fl.Q);
    derived.predicted_pressure_bar_g = p;
    if (p > SAFETY.rig.rated_pressure_bar_g) out.push(v('PRESSURE', 'flows', `predicted ${p.toFixed(2)} bar(g) exceeds the rated ${SAFETY.rig.rated_pressure_bar_g} bar(g)`, SAFETY.rig.rated_pressure_bar_g, p));
  }
  if (typeof conditions.T === 'number' && Number.isFinite(conditions.T)) {
    const pv = vaporPressureBar(conditions.T);
    const pAbs = SAFETY.rig.back_pressure_regulator_bar_g + SAFETY.rig.atmospheric_bar;
    const maxPv = SAFETY.boiling.max_fraction_of_system_pressure * pAbs;
    derived.vapor_pressure_bar = pv;
    derived.boiling_margin = 1 - pv / maxPv;
    if (pv > maxPv) out.push(v('BOILING', 'conditions.T', `${SAFETY.boiling.component} vapor pressure ${pv.toFixed(2)} bar at ${conditions.T} degC exceeds ${maxPv.toFixed(2)} bar (${SAFETY.boiling.max_fraction_of_system_pressure * 100}% of system pressure): the stream would boil`, maxPv, pv));
  }
  return { ok: out.length === 0, violations: out, derived, envelope_version: SAFETY.version };
}
