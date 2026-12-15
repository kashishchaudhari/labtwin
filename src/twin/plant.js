// The "plant" is whatever actually runs the experiment.
//
// SimulatedPlant stands in for the physical rig: it uses the SAME reaction model
// as the twin but with hidden "true" parameters, pump calibration errors, a heater
// offset and instrument noise, so the twin has to learn the real system from data
// instead of being handed the answer.
//
// To run on hardware, implement the same interface:
//   async run(cond) -> { cond, flowsSet, ir: {spectrum, quant, trace}, gc: {areas, trace, quant}, t_ss }
// with M6 serial commands for the flows, the heater controller for T, and file
// watchers on the FTIR/GC export folders. Nothing else in the app changes.

import { PRIOR, flowsFromConditions, feedConc, integratePFR, REACTOR } from './chemistry.js';
import { M6Pump, irAcquire, irQuant, gcAcquire, gcQuant } from './instruments.js';
import { mulberry32 } from './rng.js';

export const HIDDEN_TRUTH = {
  ...PRIOR,
  kf_ref: 0.045, // real kinetics ~25% slower than the textbook guess
  Ea_f: 52000,
  Keq: 3.6,
  k2_ref: 6e-5, // side reaction 1.5x worse
};

export class SimulatedPlant {
  constructor(seed = 7, truth = HIDDEN_TRUTH) {
    this.rng = mulberry32(seed);
    this.truth = truth;
    this.heaterOffset = -2.0; // block reads 2 degC hotter than the fluid really is
    this.pumps = {
      A: new M6Pump('A', { bias: 0.01 }, this.rng),
      B: new M6Pump('B', { bias: -0.005 }, this.rng),
      C: new M6Pump('C', { bias: -0.03 }, this.rng), // HCl line slightly under-delivering
    };
    this.prev = null; // last steady-state composition (for the IR transient)
    this.clock = 0; // minutes of rig time used
  }

  async run(cond) {
    const set = flowsFromConditions(cond);
    this.pumps.A.set(set.qA);
    this.pumps.B.set(set.qB);
    this.pumps.C.set(set.qC);
    const real = { qA: this.pumps.A.delivered(), qB: this.pumps.B.delivered(), qC: this.pumps.C.delivered() };
    const Q = real.qA + real.qB + real.qC;
    const tauReal = REACTOR.volume_mL / Q;
    const c0 = feedConc(real);
    const c = integratePFR(c0, cond.T + this.heaterOffset, tauReal, this.truth);

    // IR trend while the new steady state washes through (dead time + mixing lag)
    const prevX = this.prev ? this.prev.X : 0;
    const Xss = 1 - c.A / c0.A;
    const trace = [];
    const dt = tauReal / 10;
    let t_ss = null;
    for (let i = 0; i <= 50; i++) {
      const t = i * dt;
      const lag = t < tauReal ? 0 : 1 - Math.exp(-(t - tauReal) / (0.35 * tauReal));
      const X = prevX + (Xss - prevX) * lag + 0.004 * this.rng.normal();
      trace.push({ t, X });
      // steady-state rule used on the rig: >= 2 residence times elapsed and the
      // last 6 IR readings agree within 1.5% conversion -> trigger the GC sample
      if (t_ss === null && i >= 6 && t >= 2 * tauReal) {
        const w = trace.slice(-6).map((p) => p.X);
        if (Math.max(...w) - Math.min(...w) < 0.015) t_ss = t;
      }
    }
    t_ss = t_ss ?? 5 * tauReal;
    this.clock += t_ss + 12; // + GC run and sample handling

    const spectrum = irAcquire(c, this.rng);
    const gcRaw = gcAcquire(c, this.rng);
    this.prev = { X: Xss };
    return {
      cond,
      flowsSet: set,
      ir: { spectrum, quant: irQuant(spectrum), trace },
      gc: { ...gcRaw, quant: gcQuant(gcRaw.areas) },
      t_ss,
      rigMinutes: this.clock,
    };
  }
}
