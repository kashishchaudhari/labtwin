// Gaussian process regression, written out in plain JS so it runs in the browser
// and in Node without dependencies.
//   kernel:  Matérn 5/2 with one length scale per input (ARD)
//   fit:     hyperparameters by maximising the log marginal likelihood (Nelder-Mead
//            in log space, with weak priors so a handful of points stays well-posed)
//   mean:    optional prior mean function, so the GP can model the residuals of a
//            physics model instead of the raw response (used by the hybrid optimizer)

import { nelderMead } from '../twin/twin.js';

function cholesky(K) {
  const n = K.length;
  const L = Array.from({ length: n }, () => new Float64Array(n));
  for (let i = 0; i < n; i++) {
    for (let j = 0; j <= i; j++) {
      let s = K[i][j];
      for (let k = 0; k < j; k++) s -= L[i][k] * L[j][k];
      if (i === j) {
        if (s <= 0) return null;
        L[i][i] = Math.sqrt(s);
      } else L[i][j] = s / L[j][j];
    }
  }
  return L;
}

const solveLower = (L, b) => {
  const x = new Float64Array(b.length);
  for (let i = 0; i < b.length; i++) {
    let s = b[i];
    for (let k = 0; k < i; k++) s -= L[i][k] * x[k];
    x[i] = s / L[i][i];
  }
  return x;
};
const solveUpper = (L, b) => {
  const n = b.length;
  const x = new Float64Array(n);
  for (let i = n - 1; i >= 0; i--) {
    let s = b[i];
    for (let k = i + 1; k < n; k++) s -= L[k][i] * x[k];
    x[i] = s / L[i][i];
  }
  return x;
};

function matern52(a, b, ls) {
  let r2 = 0;
  for (let d = 0; d < a.length; d++) r2 += ((a[d] - b[d]) / ls[d]) ** 2;
  const r = Math.sqrt(5 * r2);
  return (1 + r + (5 / 3) * r2) * Math.exp(-r);
}

export class GP {
  /** @param mean optional function x -> prior mean (in original units) */
  constructor({ mean = null, dims = 4 } = {}) {
    this.mean = mean;
    this.dims = dims;
  }

  fit(X, y) {
    this.X = X;
    const m = this.mean ? X.map((x) => this.mean(x)) : X.map(() => 0);
    const r = y.map((v, i) => v - m[i]);
    this.mu = this.mean ? 0 : r.reduce((s, v) => s + v, 0) / r.length;
    const c = r.map((v) => v - this.mu);
    this.scale = Math.sqrt(c.reduce((s, v) => s + v * v, 0) / Math.max(c.length, 1)) || 1;
    if (this.mean) this.scale = Math.max(this.scale, 0.02); // residuals can be tiny; keep a floor
    this.z = c.map((v) => v / this.scale);

    const D = this.dims;
    // theta = [log ls_1..ls_D, log signal sd, log noise sd]
    const nll = (th) => {
      const ls = th.slice(0, D).map(Math.exp);
      const sf2 = Math.exp(2 * th[D]);
      const sn2 = Math.exp(2 * th[D + 1]) + 1e-8;
      const L = this.#chol(ls, sf2, sn2);
      if (!L) return 1e9;
      const a = solveUpper(L, solveLower(L, this.z));
      let v = 0.5 * this.z.reduce((s, zi, i) => s + zi * a[i], 0);
      for (let i = 0; i < L.length; i++) v += Math.log(L[i][i]);
      // weak log-normal priors: length scales ~0.4 of the box, signal ~1, noise ~0.1
      th.slice(0, D).forEach((t) => (v += 0.5 * ((t - Math.log(0.4)) / 1.0) ** 2));
      v += 0.5 * (th[D] / 1.0) ** 2 + 0.5 * ((th[D + 1] - Math.log(0.1)) / 1.0) ** 2;
      return v;
    };
    let best = null;
    for (const start of [[...Array(D).fill(Math.log(0.4)), 0, Math.log(0.1)], [...Array(D).fill(Math.log(1.0)), 0, Math.log(0.3)]]) {
      const r0 = nelderMead(nll, start, { step: 0.5, iters: 250 });
      if (!best || r0.f < best.f) best = r0;
    }
    const th = best.x;
    this.ls = th.slice(0, D).map(Math.exp);
    this.sf2 = Math.exp(2 * th[D]);
    this.sn2 = Math.exp(2 * th[D + 1]) + 1e-8;
    this.L = this.#chol(this.ls, this.sf2, this.sn2);
    this.alpha = solveUpper(this.L, solveLower(this.L, this.z));
    return this;
  }

  #chol(ls, sf2, sn2) {
    const n = this.X.length;
    const K = Array.from({ length: n }, (_, i) => Array.from({ length: n }, (_, j) => sf2 * matern52(this.X[i], this.X[j], ls) + (i === j ? sn2 : 0)));
    return cholesky(K);
  }

  /** returns { mean, sd } in original units */
  predict(x) {
    const k = this.X.map((xi) => this.sf2 * matern52(x, xi, this.ls));
    let mz = 0;
    for (let i = 0; i < k.length; i++) mz += k[i] * this.alpha[i];
    const v = solveLower(this.L, k);
    let varz = this.sf2;
    for (let i = 0; i < v.length; i++) varz -= v[i] * v[i];
    const prior = this.mean ? this.mean(x) : 0;
    return { mean: prior + this.mu + this.scale * mz, sd: this.scale * Math.sqrt(Math.max(varz, 1e-12)) };
  }

  describe() {
    return { length_scales: this.ls.map((v) => +v.toFixed(3)), signal_sd: +(Math.sqrt(this.sf2) * this.scale).toFixed(4), noise_sd: +(Math.sqrt(this.sn2) * this.scale).toFixed(4) };
  }
}

// Standard normal CDF (Abramowitz-Stegun 7.1.26 via erf)
export function normCdf(z) {
  const t = 1 / (1 + 0.3275911 * Math.abs(z / Math.SQRT2));
  const y = 1 - ((((1.061405429 * t - 1.453152027) * t + 1.421413741) * t - 0.284496736) * t + 0.254829592) * t * Math.exp(-(z * z) / 2);
  return z >= 0 ? 0.5 * (1 + y) : 0.5 * (1 - y);
}
