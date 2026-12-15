// Sanity checks: physics, numerics, instrument quantification, and twin learning.
// Usage: node scripts/verify.mjs
import { PRIOR, predict, flowsFromConditions, feedConc, integratePFR } from '../src/twin/chemistry.js';
import { irAcquire, irQuant, gcAcquire, gcQuant } from '../src/twin/instruments.js';
import { SimulatedPlant, HIDDEN_TRUTH } from '../src/twin/plant.js';
import { Twin } from '../src/twin/twin.js';
import { mulberry32 } from '../src/twin/rng.js';
import { BOUNDS } from '../src/twin/chemistry.js';

let fails = 0;
const check = (name, ok, detail) => { console.log(`${ok ? 'PASS' : 'FAIL'}  ${name}  ${detail}`); if (!ok) fails++; };
const rng = mulberry32(42);
const rand = () => ({ T: 30 + rng() * 90, tau: 2 + rng() * 28, ratio: 1 + rng() * 4, cat: 0.5 + rng() * 4.5 });

// 1. Equilibrium limit: at 1:1, K=4, conversion can never exceed 2/3
{
  const p = { ...PRIOR, k2_ref: 0 };
  const c = { T: 120, tau: 30, ratio: 1, cat: 5 };
  const f = flowsFromConditions(c); const c0 = feedConc(f);
  // pure 1:1 feed for the textbook case
  const out = integratePFR({ ...c0, B: c0.A }, c.T, 2000, p);
  const X = 1 - out.A / c0.A;
  check('Equilibrium limit (1:1, K=4 -> max 66.7%)', Math.abs(X - 2 / 3) < 0.002, `got ${(X * 100).toFixed(2)}%`);
}
// 2. Mass balance: acetyl groups and ethyl groups conserved over 500 random runs
{
  let worst = 0;
  for (let i = 0; i < 500; i++) {
    const c = rand(); const f = flowsFromConditions(c); const c0 = feedConc(f);
    const o = integratePFR(c0, c.T, c.tau, PRIOR);
    worst = Math.max(worst, Math.abs(o.A + o.E - c0.A) / c0.A, Math.abs(o.B + o.E + o.Cl - c0.B) / c0.B, Math.abs(o.H + o.Cl - c0.H) / Math.max(c0.H, 1e-9));
  }
  check('Mass balance over 500 random runs', worst < 1e-9, `worst relative error ${worst.toExponential(1)}`);
}
// 3. Integrator accuracy vs a 4000-step reference
{
  let worst = 0;
  for (let i = 0; i < 200; i++) {
    const c = rand(); const f = flowsFromConditions(c); const c0 = feedConc(f);
    const a = integratePFR(c0, c.T, c.tau, PRIOR), b = integratePFR(c0, c.T, c.tau, PRIOR, 4000);
    worst = Math.max(worst, Math.abs(a.A - b.A) / c0.A);
  }
  check('Integrator vs 4000-step reference (200 runs)', worst < 0.001, `worst conversion error ${(worst * 100).toFixed(3)} pts`);
}
// 4. Instruments recover the true composition
{
  const irErr = [], gcErr = [];
  for (let i = 0; i < 300; i++) {
    const c = rand(); const p = predict(c, PRIOR); const o = p.out;
    irErr.push(Math.abs(irQuant(irAcquire(o, rng)).X - p.X));
    gcErr.push(Math.abs(gcQuant(gcAcquire(o, rng).areas).X - p.X));
  }
  const mean = (a) => a.reduce((s, v) => s + v, 0) / a.length;
  check('IR quant recovers true conversion (300 runs)', mean(irErr) < 0.02, `mean error ${(mean(irErr) * 100).toFixed(2)} pts`);
  check('GC quant recovers true conversion (300 runs)', mean(gcErr) < 0.01, `mean error ${(mean(gcErr) * 100).toFixed(2)} pts`);
}
// 5. Twin learns the hidden plant: predictions on NEW conditions it never ran
{
  const plant = new SimulatedPlant(9); const twin = new Twin();
  for (const c of [{ T: 60, tau: 10, ratio: 2, cat: 2 }, { T: 80, tau: 6, ratio: 1.5, cat: 2.5 }, { T: 100, tau: 4, ratio: 3, cat: 1.5 }, { T: 70, tau: 15, ratio: 1.2, cat: 3 }]) {
    twin.add(await plant.run(c));
  }
  const before = new Twin();
  twin.calibrate();
  const errB = [], errA = [];
  for (let i = 0; i < 100; i++) {
    const c = rand();
    if (c.T < 50 || c.T > 110) continue;
    const truth = predict({ ...c, T: c.T - 2 }, HIDDEN_TRUTH).X;
    errB.push(Math.abs(before.predict(c).X - truth));
    errA.push(Math.abs(twin.predict(c).X - truth));
  }
  const mean = (a) => a.reduce((s, v) => s + v, 0) / a.length;
  check('Twin generalizes to unseen conditions after 4 runs', mean(errA) < mean(errB) / 3, `error ${(mean(errB) * 100).toFixed(1)} -> ${(mean(errA) * 100).toFixed(1)} pts on ${errA.length} new conditions`);
  const d = twin.describe();
  console.log(`      fitted kf ${d.kf_ref.toFixed(4)} (hidden ${HIDDEN_TRUTH.kf_ref}), Ea ${d.Ea_f_kJ.toFixed(1)} (hidden ${HIDDEN_TRUTH.Ea_f / 1000}), heater ${d.heaterOffset.toFixed(1)} (hidden -2.0)`);
}
console.log(fails ? `\n${fails} check(s) failed` : '\nAll checks passed');
process.exit(fails ? 1 : 0);
