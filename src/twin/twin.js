// The digital twin: the reaction model plus parameters that are re-fit to
// every measurement that comes back from the plant.
//
// Fitted (in log/offset space, with priors so one data point is still well posed):
//   s1  = ln(kf_ref / prior)     main reaction speed
//   dEa = Ea_f - prior (kJ/mol)  main reaction temperature sensitivity
//   s2  = ln(k2_ref / prior)     side reaction speed
//   dT  = heater offset (degC)   block setpoint vs fluid temperature

import { PRIOR, predict } from './chemistry.js';

export function nelderMead(f, x0, { step = 0.3, iters = 400, tol = 1e-7 } = {}) {
  const n = x0.length;
  let pts = [x0, ...x0.map((_, i) => x0.map((v, j) => (i === j ? v + step : v)))].map((x) => ({ x, f: f(x) }));
  for (let it = 0; it < iters; it++) {
    pts.sort((a, b) => a.f - b.f);
    if (Math.abs(pts[n].f - pts[0].f) < tol) break;
    const c = Array(n).fill(0);
    for (let i = 0; i < n; i++) for (let j = 0; j < n; j++) c[j] += pts[i].x[j] / n;
    const mv = (a, t) => c.map((v, j) => v + t * (a.x[j] - v));
    const w = pts[n];
    const r = mv(w, -1), fr = f(r);
    if (fr < pts[0].f) {
      const e = mv(w, -2), fe = f(e);
      pts[n] = fe < fr ? { x: e, f: fe } : { x: r, f: fr };
    } else if (fr < pts[n - 1].f) pts[n] = { x: r, f: fr };
    else {
      const k = mv(w, 0.5), fk = f(k);
      if (fk < w.f) pts[n] = { x: k, f: fk };
      else pts = pts.map((p, i) => (i === 0 ? p : { x: pts[0].x.map((v, j) => v + 0.5 * (p.x[j] - v)), f: 0 })).map((p, i) => (i === 0 ? p : { ...p, f: f(p.x) }));
    }
  }
  pts.sort((a, b) => a.f - b.f);
  return pts[0];
}

const SIGMA = { X: 0.01, logEtCl: 0.25 };
const PRIOR_SD = [0.6, 8, 0.8, 3];

export class Twin {
  constructor(base = PRIOR) {
    this.base = { ...base };
    this.theta = [0, 0, 0, 0];
    this.history = [];
    this.fitLoss = null;
  }
  params(theta = this.theta) {
    return {
      ...this.base,
      kf_ref: this.base.kf_ref * Math.exp(theta[0]),
      Ea_f: this.base.Ea_f + theta[1] * 1000,
      k2_ref: this.base.k2_ref * Math.exp(theta[2]),
    };
  }
  predict(cond, theta = this.theta) {
    return predict({ ...cond, T: cond.T + theta[3] }, this.params(theta));
  }
  add(result) {
    this.history.push(result);
  }
  calibrate() {
    if (!this.history.length) return;
    const loss = (th) => {
      let L = th.reduce((s, v, i) => s + (v / PRIOR_SD[i]) ** 2, 0);
      for (const h of this.history) {
        const p = this.predict(h.cond, th);
        const m = h.gc.quant;
        L += ((p.X - m.X) / SIGMA.X) ** 2;
        L += ((Math.log(p.etclRatio + 1e-5) - Math.log(Math.max(m.etclRatio, 0) + 1e-5)) / SIGMA.logEtCl) ** 2;
      }
      return L;
    };
    // a couple of restarts so the fit doesn't stick in a bad corner
    let best = null;
    for (const start of [this.theta, [0, 0, 0, 0], [-0.3, 3, 0.3, -1]]) {
      const r = nelderMead(loss, start, { step: 0.4, iters: 300 });
      if (!best || r.f < best.f) best = r;
    }
    this.theta = best.x;
    this.fitLoss = best.f;
  }
  describe() {
    const p = this.params();
    return {
      kf_ref: p.kf_ref,
      Ea_f_kJ: p.Ea_f / 1000,
      k2_ref: p.k2_ref,
      heaterOffset: this.theta[3],
    };
  }
}
