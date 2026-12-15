// Chooses the next experiment from the calibrated twin.
// Goal (matches how the chemists run it): land the product on a target value,
// stay inside an impurity limit, and among the conditions that do that, push
// throughput. Early on the twin is uncertain, so proposals are kept near
// conditions already tested (a trust region that widens as data comes in).

import { BOUNDS, flowsFromConditions, flowsFeasible } from './chemistry.js';

export const DEFAULT_SPEC = {
  target: 0.6, // acetic acid conversion
  tol: 0.015, // +/- band that counts as on target
  maxEtCl: 0.005, // ethyl chloride / ethyl acetate, mol/mol
};

export const START = { T: 60, tau: 10, ratio: 2, cat: 2 }; // a chemist's usual first shot

const KEYS = ['T', 'tau', 'ratio', 'cat'];
const norm = (c) => KEYS.map((k) => (c[k] - BOUNDS[k][0]) / (BOUNDS[k][1] - BOUNDS[k][0]));
const dist = (a, b) => Math.hypot(...norm(a).map((v, i) => v - norm(b)[i]));

export function meetsSpec(q, spec) {
  return Math.abs(q.X - spec.target) <= spec.tol && q.etclRatio <= spec.maxEtCl;
}

export function propose(twin, spec, rng, n = 2500) {
  const tested = twin.history.map((h) => h.cond);
  const radius = 0.22 + 0.12 * tested.length;
  let best = null;
  let fallback = null;
  for (let i = 0; i < n; i++) {
    const c = Object.fromEntries(KEYS.map((k) => [k, BOUNDS[k][0] + rng() * (BOUNDS[k][1] - BOUNDS[k][0])]));
    c.T = Math.round(c.T);
    c.tau = Math.round(c.tau * 2) / 2;
    c.ratio = Math.round(c.ratio * 10) / 10;
    c.cat = Math.round(c.cat * 10) / 10;
    if (!flowsFeasible(flowsFromConditions(c))) continue;
    const d = tested.length ? Math.min(...tested.map((t) => dist(c, t))) : 0;
    if (d > radius) continue;
    if (tested.some((t) => dist(c, t) < 0.02)) continue; // don't repeat a run
    const p = twin.predict(c);
    const miss = Math.abs(p.X - spec.target);
    const ok = miss <= spec.tol * 0.5 && p.etclRatio <= spec.maxEtCl * 0.7;
    if (ok) {
      if (!best || p.prod > best.pred.prod) best = { cond: c, pred: p };
    } else {
      const pen = miss + Math.max(0, p.etclRatio - spec.maxEtCl) * 20;
      if (!fallback || pen < fallback.pen) fallback = { cond: c, pred: p, pen };
    }
  }
  if (best) return { ...best, reason: 'Twin predicts on-target and in spec; highest throughput inside the trust region' };
  return { ...fallback, reason: 'No in-spec point predicted yet; closest move toward the target' };
}
