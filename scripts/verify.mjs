// Sanity checks: physics, numerics, instrument quantification, and twin learning.
// Usage: node scripts/verify.mjs
import { PRIOR, predict, flowsFromConditions, feedConc, integratePFR } from '../src/twin/chemistry.js';
import { irAcquire, irQuant, gcAcquire, gcQuant } from '../src/twin/instruments.js';
import { SimulatedPlant, HIDDEN_TRUTH } from '../src/twin/plant.js';
import { Twin } from '../src/twin/twin.js';
import { mulberry32 } from '../src/twin/rng.js';
import { BOUNDS } from '../src/twin/chemistry.js';
import initSqlJs from 'sql.js';
import { ProvenanceStore } from '../src/data/store.js';
import { LabPipeline } from '../src/pipeline/pipeline.js';
import { DEFAULT_SPEC } from '../src/twin/planner.js';
import { FAULTS } from '../src/twin/plant.js';
import { GP, normCdf } from '../src/optimizers/gp.js';
import { OPTIMIZERS } from '../src/optimizers/index.js';
import { step as campaignStep } from '../src/twin/campaign.js';
import { flowsFeasible, REACTOR, PUMP_LIMITS, STOCKS } from '../src/twin/chemistry.js';
import { spectralFrames, chromatogram } from '../src/twin/spectra.js';
import { ingestChecks } from '../src/pipeline/ingest.js';
import { validateJob, SAFETY, REAGENTS } from '../src/safety/envelope.js';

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

// ---------- data pipeline and provenance ----------
const SQL = await initSqlJs();
const newPipeline = async (seed, opts = {}) => {
  const store = new ProvenanceStore(SQL);
  const p = await new LabPipeline({ plant: new SimulatedPlant(seed), twin: new Twin(), store, rng: mulberry32(11), spec: DEFAULT_SPEC, seed, ...opts }).init();
  return { p, store };
};

// 7. Quality gate: no false alarms on clean runs, every injected fault caught
{
  const { p } = await newPipeline(31, { learn: false });
  const frng = mulberry32(77);
  const cond = () => ({ T: Math.round(30 + frng() * 90), tau: 2 + Math.round(frng() * 56) / 2, ratio: +(1 + frng() * 4).toFixed(1), cat: +(0.5 + frng() * 4.5).toFixed(1) });
  let falseFails = 0, falseWarns = 0;
  for (let i = 0; i < 50; i++) {
    const [a] = await p.step({ cond: cond() });
    falseFails += a.status === 'quarantined';
    falseWarns += a.checks.some((c) => !c.passed);
  }
  check('Quality gate on 50 clean runs', falseFails === 0 && falseWarns === 0, `${falseFails} wrongly quarantined, ${falseWarns} wrongly flagged`);
  const expect = { pumpStall: 'quarantined', gcNoIS: 'quarantined', irDrift: 'flagged', bubble: 'flagged' };
  for (const f of Object.keys(FAULTS)) {
    let caught = 0;
    const N = 20;
    for (let i = 0; i < N; i++) {
      const [a] = await p.step({ cond: cond(), faults: { [f]: true } });
      const ok = expect[f] === 'quarantined' ? a.status === 'quarantined' : a.checks.some((c) => !c.passed);
      caught += ok;
    }
    check(`Fault detected: ${f} (${expect[f]})`, caught === N, `${caught}/${N} runs`);
  }
}
// 8. Provenance: every measurement traces to decision, command, calibration and raw files; hashes verify
{
  const { p, store } = await newPipeline(7);
  // force both kinds of outcome: a quarantined run (missing internal standard), a stalled pump, a flagged run
  const plan = [{}, { gcNoIS: true }, {}, { pumpStall: true }, { bubble: true }, {}];
  for (const faults of plan) await p.step({ faults });
  const runs = store.all('SELECT id FROM runs');
  const complete = runs.filter((r) => {
    const L = store.lineage(r.id);
    return L && L.optimizer && L.q_a_ml_min != null && L.calibration && L.artifacts.length === 3 && L.checks.length >= 9 && L.conv_gc != null && L.telemetry_points > 0;
  }).length;
  check('Lineage complete for every run', complete === runs.length, `${complete}/${runs.length} runs trace decision → command → calibration → raw files → measurement → checks`);
  const h = await store.verifyArtifactHashes();
  check('Raw file hashes verify', h.mismatched === 0 && h.checked > 0, `${h.checked} files re-hashed, ${h.mismatched} mismatches`);
  const leaked = store.all("SELECT r.id FROM runs r WHERE r.status = 'quarantined'").length;
  check('Quarantined data never trains the twin', p.twin.history.length === store.stats().accepted, `twin trained on ${p.twin.history.length} runs = ${store.stats().accepted} accepted (${leaked} quarantined excluded)`);
  const bytes = store.export();
  const reopened = new ProvenanceStore(SQL, bytes);
  check('Database survives export and reload', reopened.stats().runs === runs.length, `${(bytes.length / 1024).toFixed(0)} kB SQLite file, ${reopened.stats().runs} runs after reload`);
}
// 9. Replay: same seeds produce byte-identical raw files
{
  const hashes = async () => {
    const { p, store } = await newPipeline(13);
    for (let i = 0; i < 4; i++) await p.step();
    return store.all('SELECT run_id, kind, hash FROM run_artifacts ORDER BY run_id, kind').map((r) => r.hash).join(',');
  };
  const a = await hashes(), b = await hashes();
  check('Replay is deterministic', a === b && a.length > 0, `${a.split(',').length} raw files identical across two independent replays`);
}


// ---------- optimizers ----------
// 10. Normal CDF accuracy against tabulated values
{
  const tab = [[0, 0.5], [1, 0.841345], [-1.96, 0.024998], [2.5, 0.99379]];
  const worst = Math.max(...tab.map(([z, p]) => Math.abs(normCdf(z) - p)));
  check('Normal CDF matches tables', worst < 1e-5, `worst error ${worst.toExponential(1)}`);
}
// 11. GP recovers a smooth 4-D function and its uncertainty is honest
{
  const g = mulberry32(3);
  const f = (u) => Math.sin(3 * u[0]) + 0.5 * u[1] * u[1] - 0.3 * u[2] + 0.2 * Math.cos(5 * u[3]);
  const X = Array.from({ length: 40 }, () => [g(), g(), g(), g()]);
  const gp = new GP().fit(X, X.map((u) => f(u) + 0.01 * g.normal()));
  let se = 0, inside = 0;
  const N = 300;
  for (let i = 0; i < N; i++) {
    const u = [g(), g(), g(), g()];
    const p = gp.predict(u);
    se += (p.mean - f(u)) ** 2;
    inside += Math.abs(p.mean - f(u)) <= 1.96 * p.sd;
  }
  const rmse = Math.sqrt(se / N), spread = 1.5; // function range is about 1.5
  check('GP fits an unseen 4-D test function', rmse < 0.1 * spread, `hold-out RMSE ${rmse.toFixed(3)} (range ~${spread})`);
  check('GP 95% intervals are calibrated', inside / N >= 0.85, `${((inside / N) * 100).toFixed(0)}% of 300 hold-out points inside the 95% band`);
}
// 12. Every optimizer proposes feasible, never-repeated conditions
{
  for (const [k, opt] of Object.entries(OPTIMIZERS)) {
    const plant = new SimulatedPlant(5), twin = new Twin(), rng = mulberry32(2);
    let ok = true;
    const seen = new Set();
    for (let i = 0; i < 6; i++) {
      const r = await campaignStep({ plant, twin, spec: DEFAULT_SPEC, rng, optimizer: opt, calibrate: k === 'twin' || k === 'hybrid' });
      const key = JSON.stringify(r.cond);
      ok &&= flowsFeasible(r.flows) && !seen.has(key);
      seen.add(key);
    }
    check(`Optimizer ${k}: feasible, no repeats`, ok, `6 proposals within pump limits and all distinct`);
  }
}

// 13. Spectral stream and asynchronous GC: ingestion checks flag sensor faults, not clean runs
{
  const start = '2027-01-04T09:00:00Z';
  const tally = {};
  for (const fault of [null, 'bubble', 'irDrift']) {
    tally[fault] = { spectra_complete: 0, ir_cell_signal: 0, gc_timing: 0, ir_gc_aligned: 0 };
    for (let seed = 1; seed <= 20; seed++) {
      const plant = new SimulatedPlant(seed);
      const res = await plant.run({ T: 40 + seed * 3, tau: 2 + seed, ratio: 1 + (seed % 5), cat: 0.5 + (seed % 4) }, { faults: fault ? { [fault]: true } : {} });
      const frames = spectralFrames(res, { runId: `v${seed}`, fault });
      const chrom = chromatogram(res, { runId: `v${seed}`, startIso: start });
      for (const c of ingestChecks({ frames, expectedFrames: frames.length, chrom, startIso: start, steadyAt: res.t_ss, gcConversion: res.gc.quant.X })) tally[fault][c.id] += !c.passed;
    }
  }
  const clean = Object.values(tally.null).reduce((a, b) => a + b, 0);
  check('Ingestion checks on 20 clean runs', clean === 0, `${clean} false flags across ${Object.keys(tally.null).length} checks`);
  check('Gas bubble in the IR cell flagged from the spectra', tally.bubble.ir_cell_signal === 20, `${tally.bubble.ir_cell_signal}/20`);
  check('Fouled IR probe flagged at the aligned GC sample', tally.irDrift.ir_gc_aligned >= 16, `${tally.irDrift.ir_gc_aligned}/20 (the fit-residual check catches the rest)`);
  const plant = new SimulatedPlant(3);
  const res = await plant.run({ T: 70, tau: 10, ratio: 2, cat: 2 });
  const frames = spectralFrames(res, { runId: 'skew' });
  const chrom = chromatogram(res, { runId: 'skew', startIso: start });
  const skewed = { ...chrom, gc_clock_injected_at: new Date(Date.parse(chrom.gc_clock_injected_at) + 30000).toISOString() };
  const late = ingestChecks({ frames: frames.filter((f) => f.seq !== 50), expectedFrames: frames.length, chrom: skewed, startIso: start, steadyAt: res.t_ss, gcConversion: res.gc.quant.X });
  const byId = Object.fromEntries(late.map((c) => [c.id, c]));
  check('A dropped spectrum and a 30 s GC clock skew are both flagged', !byId.spectra_complete.passed && !byId.gc_timing.passed && Math.abs(byId.gc_timing.alignment.gc_clock_skew_s - 30) < 2,
    `skew measured ${byId.gc_timing.alignment.gc_clock_skew_s.toFixed(1)} s; alignment still uses the rig trigger`);
}
// 14. Safety envelope matches the rig the simulator models, and covers the optimizers' search box
{
  const same = SAFETY.rig.reactor_volume_mL === REACTOR.volume_mL && Math.abs(SAFETY.rig.back_pressure_regulator_bar_g - REACTOR.bpr_psi * 0.0689476) < 0.01 &&
    SAFETY.rig.pump_flow_mL_min[0] === PUMP_LIMITS.min && SAFETY.rig.pump_flow_mL_min[1] === PUMP_LIMITS.max &&
    REAGENTS.reagents.acetic_acid.conc_M.AcOH === STOCKS.A.AcOH && REAGENTS.reagents.ethanol.conc_M.EtOH === STOCKS.B.EtOH &&
    REAGENTS.reagents.hcl_ethanol_1p25M.conc_M.HCl === STOCKS.C.HCl && REAGENTS.reagents.hcl_ethanol_1p25M.conc_M.EtOH === STOCKS.C.EtOH;
  let unsafe = 0, n = 0;
  const rng = mulberry32(9);
  for (let i = 0; i < 2000; i++) {
    const c = Object.fromEntries(Object.entries(BOUNDS).map(([k, [lo, hi]]) => [k, lo + rng() * (hi - lo)]));
    if (!flowsFeasible(flowsFromConditions(c))) continue; // the optimizers never propose these
    n++;
    unsafe += !validateJob({ conditions: c }).ok;
  }
  check('Safety contract matches the simulated rig', same, 'volume, back pressure, pump range and stock concentrations agree');
  check('Every condition the optimizers can propose is inside the envelope', unsafe === 0, `${n} random pump-feasible conditions from the search box, ${unsafe} unsafe`);
}

console.log(fails ? `\n${fails} check(s) failed` : '\nAll checks passed');
process.exit(fails ? 1 : 0);
