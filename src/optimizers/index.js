// Pluggable optimizers. Each one answers the same question: given the accepted
// runs so far, which conditions should the rig run next?
//   twin    physics model fitted to the data + trust region (the original planner)
//   gp      Gaussian-process Bayesian optimization, no chemistry knowledge at all
//   hybrid  physics-informed BO: GP models what the twin gets wrong (its residuals)
//   random  random feasible conditions, the baseline everything should beat
//
// The GP-based ones use constrained Bayesian optimization: probability that a run
// lands on target AND stays under the impurity limit, times the throughput it would
// add over the best in-spec run so far.

import { BOUNDS, flowsFromConditions, flowsFeasible, feedConc } from '../twin/chemistry.js';
import { propose as twinPropose } from '../twin/planner.js';
import { GP, normCdf } from './gp.js';

const KEYS = ['T', 'tau', 'ratio', 'cat'];
export const toUnit = (c) => KEYS.map((k) => (c[k] - BOUNDS[k][0]) / (BOUNDS[k][1] - BOUNDS[k][0]));
const fromUnit = (u) => Object.fromEntries(KEYS.map((k, i) => [k, BOUNDS[k][0] + u[i] * (BOUNDS[k][1] - BOUNDS[k][0])]));
const dist = (a, b) => Math.hypot(...a.map((v, i) => v - b[i]));

function randomCond(rng) {
  const c = Object.fromEntries(KEYS.map((k) => [k, BOUNDS[k][0] + rng() * (BOUNDS[k][1] - BOUNDS[k][0])]));
  c.T = Math.round(c.T);
  c.tau = Math.round(c.tau * 2) / 2;
  c.ratio = Math.round(c.ratio * 10) / 10;
  c.cat = Math.round(c.cat * 10) / 10;
  return c;
}

function candidates(rng, n, tested) {
  const out = [];
  const testedU = tested.map(toUnit);
  for (let i = 0; i < n * 3 && out.length < n; i++) {
    const c = randomCond(rng);
    if (!flowsFeasible(flowsFromConditions(c))) continue;
    const u = toUnit(c);
    if (testedU.some((t) => dist(u, t) < 0.02)) continue;
    out.push({ c, u });
  }
  return out;
}

// Ethyl acetate output if a run at these conditions hits the conversion target exactly
const valueAtTarget = (c, spec) => {
  const f = flowsFromConditions(c);
  return spec.target * feedConc(f).A * f.Q * 60;
};
const measuredProd = (h) => h.gc.quant.E * flowsFromConditions(h.cond).Q * 60;
const logEtcl = (r) => Math.log10(Math.max(r, 0) + 1e-5);

function constrainedBO({ history, spec, rng, mean = null, label }) {
  const X = history.map((h) => toUnit(h.cond));
  const gpX = new GP({ mean: mean?.X }).fit(X, history.map((h) => h.gc.quant.X));
  const gpE = new GP({ mean: mean?.E }).fit(X, history.map((h) => logEtcl(h.gc.quant.etclRatio)));
  const inSpec = history.filter((h) => Math.abs(h.gc.quant.X - spec.target) <= spec.tol && h.gc.quant.etclRatio <= spec.maxEtCl);
  const best = inSpec.length ? Math.max(...inSpec.map(measuredProd)) : null;
  const lim = logEtcl(spec.maxEtCl);

  let top = null;
  for (const { c, u } of candidates(rng, 1500, history.map((h) => h.cond))) {
    const px = gpX.predict(u);
    const pOn = normCdf((spec.target + spec.tol - px.mean) / px.sd) - normCdf((spec.target - spec.tol - px.mean) / px.sd);
    const pe = gpE.predict(u);
    const pOk = normCdf((lim - pe.mean) / pe.sd);
    const pf = pOn * pOk;
    const v = valueAtTarget(c, spec);
    const acq = best === null ? pf : pf * Math.max(v - best, 0);
    if (!top || acq > top.acq || (top.acq === 0 && acq === 0 && pf > top.pf)) top = { c, acq, pf, pOn, pOk, v };
  }
  const gain =
    best === null ? 'no in-spec run yet, so maximising the chance of one'
    : top.acq >= 1 ? `expected gain ${top.acq.toFixed(0)} mmol/h over best ${best.toFixed(0)}`
    : `nothing expected to beat best ${best.toFixed(0)} mmol/h, so confirming the most reliable in-spec region`;
  return {
    cond: top.c,
    reason: `${label}: P(on target) ${top.pOn.toFixed(2)} × P(impurity ok) ${top.pOk.toFixed(2)}; ${gain}`,
    diagnostics: { gp_conversion: gpX.describe(), gp_impurity: gpE.describe(), p_feasible: +top.pf.toFixed(3) },
  };
}

export const OPTIMIZERS = {
  twin: {
    id: 'twin-trust-region/0.2',
    label: 'Physics twin (trust region)',
    propose: ({ twin, spec, rng }) => twinPropose(twin, spec, rng),
  },
  gp: {
    id: 'gp-constrained-bo/0.1',
    label: 'Gaussian-process Bayesian optimization',
    propose: ({ twin, spec, rng }) => {
      const history = twin.history;
      if (history.length < 3) {
        // initial space-filling design: farthest point from everything tested
        const tested = history.map((h) => toUnit(h.cond));
        const pool = candidates(rng, 400, history.map((h) => h.cond));
        const pick = pool.reduce((b, p) => {
          const d = Math.min(...tested.map((t) => dist(p.u, t)));
          return !b || d > b.d ? { ...p, d } : b;
        }, null);
        return { cond: pick.c, reason: 'GP-BO: initial space-filling design (needs 3 points before modelling)' };
      }
      return constrainedBO({ history, spec, rng, label: 'GP-BO' });
    },
  },
  hybrid: {
    id: 'twin-residual-bo/0.1',
    label: 'Hybrid: physics twin + GP on its errors',
    propose: ({ twin, spec, rng }) => {
      const cache = new Map();
      const pred = (u) => {
        const key = u.join(',');
        if (!cache.has(key)) cache.set(key, twin.predict(fromUnit(u)));
        return cache.get(key);
      };
      const mean = { X: (u) => pred(u).X, E: (u) => logEtcl(pred(u).etclRatio) };
      return constrainedBO({ history: twin.history, spec, rng, mean, label: 'Hybrid BO' });
    },
  },
  random: {
    id: 'random-search/1.0',
    label: 'Random search (baseline)',
    propose: ({ twin, rng }) => {
      const [p] = candidates(rng, 1, twin.history.map((h) => h.cond));
      return { cond: p.c, reason: 'Random feasible conditions (baseline)' };
    },
  },
};
