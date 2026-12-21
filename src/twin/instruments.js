// Simulated instruments: VICI M6 pumps, inline FTIR (carbonyl region), at-line GC-FID.
// Each one produces raw data the way the real instrument would (flows with error,
// a spectrum, a chromatogram) and a separate quant step turns raw data into numbers.
// When hardware is attached, the raw-data side is replaced; the quant side stays.

// ---------- M6 pumps ----------
export class M6Pump {
  constructor(id, { bias = 0, cv = 0.004 } = {}, rng) {
    this.id = id;
    this.bias = bias; // systematic calibration error (fraction)
    this.cv = cv; // run-to-run noise
    this.rng = rng;
    this.setpoint = 0;
  }
  set(flow) {
    this.setpoint = flow;
  }
  delivered() {
    return this.setpoint * (1 + this.bias + this.cv * this.rng.normal());
  }
}

// ---------- inline FTIR ----------
export const IR_AXIS = Array.from({ length: 126 }, (_, i) => 1600 + i * 2); // cm^-1
const gauss = (x, mu, s) => Math.exp(-0.5 * ((x - mu) / s) ** 2);
// Pure-component band shapes, absorbance per mol/L (ATR probe)
export const IR_BANDS = {
  AcOH: { center: 1712, width: 12, eps: 0.055, label: 'Acetic acid C=O' },
  E: { center: 1741, width: 9, eps: 0.07, label: 'Ethyl acetate C=O' },
  W: { center: 1642, width: 24, eps: 0.03, label: 'Water bend' },
};
export const pureBand = (key) => IR_AXIS.map((x) => IR_BANDS[key].eps * gauss(x, IR_BANDS[key].center, IR_BANDS[key].width));

export function irAcquire(c, rng, noise = 0.0015) {
  const off = 0.01 * rng.normal();
  const slope = 0.00002 * rng.normal();
  const a = pureBand('AcOH'), e = pureBand('E'), w = pureBand('W');
  return IR_AXIS.map((x, i) => c.A * a[i] + c.E * e[i] + c.W * w[i] + off + slope * (x - 1700) + noise * rng.normal());
}

// Classical least squares: spectrum = sum(conc_k * pure_k) + offset + slope
function solve(M, b) {
  const n = b.length;
  const A = M.map((r, i) => [...r, b[i]]);
  for (let i = 0; i < n; i++) {
    let p = i;
    for (let r = i + 1; r < n; r++) if (Math.abs(A[r][i]) > Math.abs(A[p][i])) p = r;
    [A[i], A[p]] = [A[p], A[i]];
    for (let r = 0; r < n; r++) {
      if (r === i) continue;
      const f = A[r][i] / A[i][i];
      for (let k = i; k <= n; k++) A[r][k] -= f * A[i][k];
    }
  }
  return A.map((r, i) => r[n] / r[i]);
}

export function irQuant(spectrum) {
  const basis = [pureBand('AcOH'), pureBand('E'), pureBand('W'), IR_AXIS.map(() => 1), IR_AXIS.map((x) => x - 1700)];
  const m = basis.length;
  const XtX = Array.from({ length: m }, (_, i) => Array.from({ length: m }, (_, j) => basis[i].reduce((s, v, k) => s + v * basis[j][k], 0)));
  const Xty = basis.map((b) => b.reduce((s, v, k) => s + v * spectrum[k], 0));
  const coef = solve(XtX, Xty);
  const [A, E, W] = coef;
  const resid = spectrum.map((y, k) => y - basis.reduce((s, b, j) => s + coef[j] * b[k], 0));
  const residualRms = Math.sqrt(resid.reduce((s, r) => s + r * r, 0) / resid.length);
  return { A, E, W, X: E / (A + E), residualRms };
}

// ---------- at-line GC-FID ----------
// 50 uL reactor aliquot quenched into 1.0 mL cold acetonitrile with 0.050 M chlorobenzene (internal standard)
export const GC = {
  dilution: 21,
  is_conc: 0.05,
  peaks: {
    Cl: { rt: 1.42, rf: 1.6, label: 'Ethyl chloride' },
    B: { rt: 1.95, rf: 1.5, label: 'Ethanol' },
    E: { rt: 2.71, rf: 2.9, label: 'Ethyl acetate' },
    A: { rt: 3.86, rf: 1.1, label: 'Acetic acid', tail: true },
    IS: { rt: 5.2, rf: 5.6, label: 'Chlorobenzene (IS)' },
  },
  axis: Array.from({ length: 601 }, (_, i) => i * 0.01), // 0-6 min
};

export function gcAcquire(c, rng, rsd = 0.015, { isFactor = 1 } = {}) {
  const conc = { Cl: c.Cl, B: c.B, E: c.E, A: c.A };
  const areas = {};
  for (const [k, pk] of Object.entries(GC.peaks)) {
    const cc = k === 'IS' ? GC.is_conc : conc[k] / GC.dilution;
    areas[k] = Math.max(0, pk.rf * cc * 1e4 * (1 + rsd * rng.normal()));
  }
  areas.IS *= isFactor; // isFactor < 1 simulates an internal standard that was not dosed
  const s = 0.022;
  const trace = GC.axis.map((t) => {
    let y = 0.4 * rng.normal() + 2;
    for (const [k, pk] of Object.entries(GC.peaks)) {
      const h = areas[k] / (s * Math.sqrt(2 * Math.PI));
      const sig = pk.tail && t > pk.rt ? s * 2.2 : s;
      y += (h * (pk.tail ? s / ((s + s * 2.2) / 2) : 1)) * gauss(t, pk.rt, sig) / 60;
    }
    return y;
  });
  return { areas, trace };
}

// Expected internal-standard peak area for a correctly prepared sample
export const GC_IS_EXPECTED_AREA = GC.peaks.IS.rf * GC.is_conc * 1e4;

export function gcQuant(areas) {
  const c = {};
  for (const k of ['Cl', 'B', 'E', 'A']) {
    c[k] = (areas[k] / areas.IS) * (GC.peaks.IS.rf / GC.peaks[k].rf) * GC.is_conc * GC.dilution;
  }
  return { ...c, X: c.E / (c.E + c.A), etclRatio: c.E > 0 ? c.Cl / c.E : 0 };
}
