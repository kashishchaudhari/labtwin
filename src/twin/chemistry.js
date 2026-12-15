// Reaction model for the case study:
//   HCl-catalyzed Fischer esterification in continuous flow
//   CH3COOH + EtOH  <=>  CH3COOEt + H2O        (r1, reversible, acid catalyzed)
//   HCl + EtOH       ->  EtCl + H2O            (r2, side reaction, eats the catalyst)
//
// Units: concentration mol/L (M), flow mL/min, time min, temperature degC.
// Every number in PRIOR is a starting guess in a plausible literature range.
// The digital twin recalibrates these against measured data; they are not
// meant to be quoted as reference values.

export const R_GAS = 8.314; // J/mol/K

// Stock solutions loaded on the three M6 pumps
export const STOCKS = {
  A: { label: 'Glacial acetic acid', AcOH: 17.4 },
  B: { label: 'Absolute ethanol', EtOH: 17.1 },
  C: { label: '1.25 M HCl in ethanol', HCl: 1.25, EtOH: 16.6 },
};

export const REACTOR = {
  volume_mL: 10, // PFA coil, 1/16" ID, ~5 m
  bpr_psi: 100, // keeps ethanol liquid above its boiling point
};

export const PUMP_LIMITS = { min: 0.005, max: 10 }; // mL/min per channel; set to your M6 spec

// Search box for the planner (what a chemist would let the robot change)
export const BOUNDS = {
  T: [30, 120], // degC
  tau: [2, 30], // residence time, min
  ratio: [1, 5], // EtOH : AcOH molar ratio
  cat: [0.5, 5], // HCl, mol% relative to AcOH
};

export const PRIOR = {
  kf_ref: 0.06, // M^-2 min^-1 at Tref, rate = kf*[H+]*([A][B]-[E][W]/K)
  Ea_f: 48000, // J/mol
  Keq: 4.0, // esterification equilibrium constant (roughly T independent)
  k2_ref: 4e-5, // M^-1 min^-1 at Tref, rate = k2*[HCl]*[EtOH]
  Ea_2: 95000, // J/mol
  Tref: 333.15, // 60 degC
};

const arr = (k, T, ref, Ea) => k * Math.exp((-Ea / R_GAS) * (1 / T - 1 / ref));

// Turn chemist-facing conditions into three pump flow rates.
export function flowsFromConditions({ tau, ratio, cat }, V = REACTOR.volume_mL) {
  const Q = V / tau;
  // per unit of qA
  const qC_per = (cat / 100) * STOCKS.A.AcOH / STOCKS.C.HCl;
  const qB_per = (ratio * STOCKS.A.AcOH - STOCKS.C.EtOH * qC_per) / STOCKS.B.EtOH;
  const qA = Q / (1 + Math.max(qB_per, 0) + qC_per);
  return { qA, qB: Math.max(qB_per, 0) * qA, qC: qC_per * qA, Q };
}

export function flowsFeasible(f) {
  return ['qA', 'qB', 'qC'].every((k) => f[k] >= PUMP_LIMITS.min && f[k] <= PUMP_LIMITS.max);
}

// Concentrations right after the cross mixer (volumes assumed additive)
export function feedConc({ qA, qB, qC }) {
  const Q = qA + qB + qC;
  return {
    A: (STOCKS.A.AcOH * qA) / Q,
    B: (STOCKS.B.EtOH * qB + STOCKS.C.EtOH * qC) / Q,
    E: 0,
    W: 0,
    H: (STOCKS.C.HCl * qC) / Q,
    Cl: 0, // ethyl chloride
  };
}

function rhs(c, kf, K, k2) {
  const H = Math.max(c.H, 0);
  const r1 = kf * H * (c.A * c.B - (c.E * c.W) / K);
  const r2 = k2 * H * Math.max(c.B, 0);
  return { A: -r1, B: -r1 - r2, E: r1, W: r1 + r2, H: -r2, Cl: r2 };
}

const KEYS = ['A', 'B', 'E', 'W', 'H', 'Cl'];
const add = (c, d, h) => Object.fromEntries(KEYS.map((k) => [k, c[k] + h * d[k]]));

// Ideal plug-flow reactor: integrate along residence time with RK4
export function integratePFR(c0, T_C, tau, p, steps = null) {
  const T = T_C + 273.15;
  const kf = arr(p.kf_ref, T, p.Tref, p.Ea_f);
  const k2 = arr(p.k2_ref, T, p.Tref, p.Ea_2);
  if (!steps) {
    // fastest local time scale -> keep RK4 step well inside its stability limit
    const lam = kf * c0.H * (c0.A + c0.B + (2 * c0.A) / p.Keq) + k2 * c0.B;
    steps = Math.min(100000, Math.max(24, Math.ceil((lam * tau) / 0.7)));
  }
  let c = { ...c0 };
  const h = tau / steps;
  for (let i = 0; i < steps; i++) {
    const d1 = rhs(c, kf, p.Keq, k2);
    const d2 = rhs(add(c, d1, h / 2), kf, p.Keq, k2);
    const d3 = rhs(add(c, d2, h / 2), kf, p.Keq, k2);
    const d4 = rhs(add(c, d3, h), kf, p.Keq, k2);
    c = Object.fromEntries(KEYS.map((k) => [k, c[k] + (h / 6) * (d1[k] + 2 * d2[k] + 2 * d3[k] + d4[k])]));
  }
  return c;
}

// Outputs the campaign cares about
export function summarize(c0, c, Q) {
  return {
    X: 1 - c.A / c0.A, // acetic acid conversion
    etclRatio: c.E > 1e-9 ? c.Cl / c.E : 0, // ethyl chloride per ethyl acetate (mol/mol)
    prod: c.E * Q * 60, // ethyl acetate productivity, mmol/h
    out: c,
  };
}

export function predict(cond, p = PRIOR) {
  const flows = flowsFromConditions(cond);
  const c0 = feedConc(flows);
  const c = integratePFR(c0, cond.T, cond.tau, p);
  return { ...summarize(c0, c, flows.Q), flows, c0 };
}
