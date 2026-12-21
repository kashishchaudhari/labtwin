// Head-to-head optimizer benchmark on identical simulated plants.
// Every optimizer gets the same 20 hidden plants (same seeds, same noise) and the
// same budget, and starts from the same standard first run.
// Usage: node scripts/benchmark_optimizers.mjs [seeds=20] [budget=16]
import { writeFileSync, mkdirSync } from 'node:fs';
import { SimulatedPlant } from '../src/twin/plant.js';
import { Twin } from '../src/twin/twin.js';
import { mulberry32 } from '../src/twin/rng.js';
import { step } from '../src/twin/campaign.js';
import { DEFAULT_SPEC } from '../src/twin/planner.js';
import { OPTIMIZERS } from '../src/optimizers/index.js';

const seeds = +(process.argv[2] || 20);
const budget = +(process.argv[3] || 16);
const checkpoints = [8, budget];
const median = (a) => {
  const s = [...a].sort((x, y) => x - y);
  return s.length % 2 ? s[(s.length - 1) / 2] : (s[s.length / 2 - 1] + s[s.length / 2]) / 2;
};

const results = {};
const rows = ['optimizer,seed,run,T_C,tau_min,ratio,cat_mol_pct,gc_X,etcl_ratio,etoac_mmol_h,in_spec'];
for (const [key, opt] of Object.entries(OPTIMIZERS)) {
  const t0 = Date.now();
  const per = [];
  for (let s = 1; s <= seeds; s++) {
    const plant = new SimulatedPlant(100 + s), twin = new Twin(), rng = mulberry32(s);
    const log = [];
    for (let i = 0; i < budget; i++) {
      const r = await step({ plant, twin, spec: DEFAULT_SPEC, rng, optimizer: opt, calibrate: key === 'twin' || key === 'hybrid' });
      log.push(r);
      rows.push([key, s, i + 1, r.cond.T, r.cond.tau, r.cond.ratio, r.cond.cat, r.measured.X_gc.toFixed(4), r.measured.etclRatio.toFixed(5), r.measured.prod.toFixed(1), r.inSpec].join(','));
    }
    per.push(log);
  }
  const summary = { label: opt.label, id: opt.id };
  for (const b of checkpoints) {
    const firsts = per.map((l) => l.slice(0, b).findIndex((r) => r.inSpec)).map((i) => (i < 0 ? null : i + 1));
    const bests = per.map((l) => Math.max(0, ...l.slice(0, b).filter((r) => r.inSpec).map((r) => r.measured.prod)));
    summary[`budget_${b}`] = {
      campaigns_reaching_spec: firsts.filter((f) => f !== null).length,
      median_runs_to_first_in_spec: firsts.every((f) => f === null) ? null : median(firsts.map((f) => f ?? b + 1)),
      median_best_in_spec_mmol_h: Math.round(median(bests)),
      worst_best_in_spec_mmol_h: Math.round(Math.min(...bests)),
    };
  }
  summary.seconds = +((Date.now() - t0) / 1000).toFixed(1);
  results[key] = summary;
  console.log(key, JSON.stringify(summary));
}
mkdirSync('results', { recursive: true });
writeFileSync('results/optimizer_benchmark.json', JSON.stringify({ seeds, budget, spec: DEFAULT_SPEC, results }, null, 2));
writeFileSync('results/optimizer_benchmark_runs.csv', rows.join('\n') + '\n');
