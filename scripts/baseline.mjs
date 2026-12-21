// Baseline study: run 500 clean experiments (no faults) and measure how much each
// quality metric varies from normal noise alone. The quality-gate thresholds in
// src/pipeline/quality.js are set from these numbers.
// Usage: node scripts/baseline.mjs
import { writeFileSync, mkdirSync } from 'node:fs';
import initSqlJs from 'sql.js';
import { ProvenanceStore } from '../src/data/store.js';
import { LabPipeline } from '../src/pipeline/pipeline.js';
import { THRESHOLDS } from '../src/pipeline/quality.js';
import { SimulatedPlant } from '../src/twin/plant.js';
import { Twin } from '../src/twin/twin.js';
import { mulberry32 } from '../src/twin/rng.js';
import { DEFAULT_SPEC } from '../src/twin/planner.js';

const SQL = await initSqlJs();
const metrics = { mass_balance_pct: [], worst_flow_dev_pct: [], ir_gc_gap_pts: [], ir_fit_residual_au: [] };
for (const seed of [101, 102, 103, 104, 105]) {
  const p = await new LabPipeline({ plant: new SimulatedPlant(seed), twin: new Twin(), store: new ProvenanceStore(SQL), rng: mulberry32(11), spec: DEFAULT_SPEC, seed, learn: false }).init();
  const r = mulberry32(900 + seed);
  for (let i = 0; i < 100; i++) {
    const cond = { T: Math.round(30 + r() * 90), tau: 2 + Math.round(r() * 56) / 2, ratio: +(1 + r() * 4).toFixed(1), cat: +(0.5 + r() * 4.5).toFixed(1) };
    const [a] = await p.step({ cond });
    const d = (id) => a.checks.find((k) => k.id === id).detail;
    metrics.mass_balance_pct.push(+d('mass_balance').match(/\(([+-][\d.]+)%\)/)[1]);
    metrics.worst_flow_dev_pct.push(Math.abs(+d('flow_matches_command').match(/: ([+-][\d.]+)%/)[1]));
    metrics.ir_gc_gap_pts.push(+d('ir_gc_agreement').match(/by ([\d.]+) points/)[1]);
    metrics.ir_fit_residual_au.push(+d('ir_fit_residual').match(/residual ([\d.]+)/)[1]);
  }
}
const limits = { mass_balance_pct: THRESHOLDS.massBalance * 100, worst_flow_dev_pct: THRESHOLDS.flowDeviation * 100, ir_gc_gap_pts: THRESHOLDS.irGcGap * 100, ir_fit_residual_au: THRESHOLDS.irResidual };
const out = {};
for (const [k, a] of Object.entries(metrics)) {
  const mean = a.reduce((s, v) => s + v, 0) / a.length;
  const sd = Math.sqrt(a.reduce((s, v) => s + (v - mean) ** 2, 0) / a.length);
  out[k] = { runs: a.length, mean: +mean.toFixed(4), sd: +sd.toFixed(4), min: Math.min(...a), max: Math.max(...a), limit: limits[k], sigmas_to_limit: sd ? +((limits[k] - Math.abs(mean)) / sd).toFixed(1) : null };
}
mkdirSync('results', { recursive: true });
writeFileSync('results/baseline.json', JSON.stringify(out, null, 2));
console.table(out);
