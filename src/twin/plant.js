// The "plant" is whatever actually runs the experiment.
//
// SimulatedPlant stands in for the physical rig: it uses the SAME reaction model
// as the twin but with hidden "true" parameters, pump calibration errors, a heater
// offset and instrument noise, so the twin has to learn the real system from data
// instead of being handed the answer.
//
// To run on hardware, implement the same interface:
//   async run(cond, {faults}) -> { cond, flowsSet, ir: {spectrum, quant, trace}, gc: {areas, trace, quant},
//                                  telemetry: [{t, channel, value}], t_ss }
// with M6 serial commands for the flows, the heater controller for T, and file
// watchers on the FTIR/GC export folders. Nothing else in the app changes.

import { PRIOR, flowsFromConditions, feedConc, integratePFR, REACTOR } from './chemistry.js';
import { M6Pump, irAcquire, irQuant, gcAcquire, gcQuant, IR_AXIS } from './instruments.js';
import { mulberry32 } from './rng.js';

export const HIDDEN_TRUTH = {
  ...PRIOR,
  kf_ref: 0.045, // real kinetics ~25% slower than the textbook guess
  Ea_f: 52000,
  Keq: 3.6,
  k2_ref: 6e-5, // side reaction 1.5x worse
};

// Faults that can be injected into a run (each one is something that really goes wrong on a flow rig)
export const FAULTS = {
  pumpStall: 'Pump C (HCl line) stalls: no catalyst reaches the reactor',
  irDrift: 'FTIR baseline drifts (probe fouling): IR conversion reads wrong',
  bubble: 'Gas bubble passes the IR cell: spike in IR and pressure telemetry',
  gcNoIS: 'Internal standard not dosed into the GC vial',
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
    // Separate random stream for telemetry noise, so adding telemetry does not change
    // any of the chemistry/instrument numbers the benchmark depends on.
    this.trng = mulberry32(seed + 7919);
  }

  async run(cond, { faults = {} } = {}) {
    const set = flowsFromConditions(cond);
    this.pumps.A.set(set.qA);
    this.pumps.B.set(set.qB);
    this.pumps.C.set(set.qC);
    const real = { qA: this.pumps.A.delivered(), qB: this.pumps.B.delivered(), qC: this.pumps.C.delivered() };
    if (faults.pumpStall) real.qC *= 0.02; // stalled pump barely moves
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
    const startClock = this.clock;
    this.clock += t_ss + 12; // + GC run and sample handling

    let spectrum = irAcquire(c, this.rng);
    if (faults.irDrift) {
      // fouled ATR probe: broad baseline bump under the carbonyl bands
      spectrum = spectrum.map((y, i) => y + 0.09 * Math.exp(-0.5 * ((IR_AXIS[i] - 1748) / 22) ** 2));
    }
    const gcRaw = gcAcquire(c, this.rng, 0.015, { isFactor: faults.gcNoIS ? 0.03 : 1 });
    const irq = irQuant(spectrum);
    this.prev = { X: Xss };

    // Telemetry: what the rig's sensors stream while the run settles (one tick per trace point)
    const bubbleAt = faults.bubble ? Math.floor(trace.length * 0.8) : -1;
    const telemetry = [];
    trace.forEach((p, i) => {
      const n = () => this.trng.normal();
      const bubble = bubbleAt >= 0 && (i === bubbleAt || i === bubbleAt + 1);
      const irX = (faults.irDrift ? p.X + (irq.X - Xss) : p.X) + (bubble ? 0.35 : 0);
      trace[i] = { t: p.t, X: irX };
      telemetry.push(
        { t: p.t, channel: 'T_block_C', value: cond.T + 0.15 * n() },
        { t: p.t, channel: 'P_bar', value: (bubble ? 5.1 : 6.9) + 0.04 * n() },
        { t: p.t, channel: 'flow_A_mL_min', value: real.qA * (1 + 0.004 * n()) },
        { t: p.t, channel: 'flow_B_mL_min', value: real.qB * (1 + 0.004 * n()) },
        { t: p.t, channel: 'flow_C_mL_min', value: real.qC * (1 + 0.004 * n()) },
        { t: p.t, channel: 'ir_conversion', value: irX },
      );
    });

    return {
      cond,
      flowsSet: set,
      ir: { spectrum, quant: irq, trace },
      gc: { ...gcRaw, quant: gcQuant(gcRaw.areas) },
      telemetry,
      t_ss,
      startClock,
      rigMinutes: this.clock,
    };
  }
}
