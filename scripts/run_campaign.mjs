// Headless benchmark: closed-loop twin campaign vs. a 3x3x3x3 factorial screen.
// Usage: node scripts/run_campaign.mjs [seeds=20] [budget=8]
import { writeFileSync, mkdirSync } from 'node:fs';
import { SimulatedPlant } from '../src/twin/plant.js';
import { Twin } from '../src/twin/twin.js';
import { mulberry32 } from '../src/twin/rng.js';
import { runCampaign } from '../src/twin/campaign.js';
import { DEFAULT_SPEC, meetsSpec } from '../src/twin/planner.js';
import { flowsFromConditions, flowsFeasible } from '../src/twin/chemistry.js';

const seeds = +(process.argv[2] || 20);
const budget = +(process.argv[3] || 8);
const spec = DEFAULT_SPEC;
const median = (a) => { const s = [...a].sort((x, y) => x - y); return s.length % 2 ? s[(s.length - 1) / 2] : (s[s.length / 2 - 1] + s[s.length / 2]) / 2; };

// Baseline: full factorial screen, 3 levels per variable = 81 runs on the same plant
async function factorial(seed) {
  const plant = new SimulatedPlant(seed);
  let best = null, hits = 0, runs = 0;
  for (const T of [50, 80, 110]) for (const tau of [3, 8, 20]) for (const ratio of [1.2, 2.5, 4]) for (const cat of [1, 2.5, 4]) {
    const c = { T, tau, ratio, cat };
    if (!flowsFeasible(flowsFromConditions(c))) continue;
    const r = await plant.run(c);
    runs++;
    const q = r.gc.quant;
    const prod = q.E * r.flowsSet.Q * 60;
    if (meetsSpec(q, spec)) { hits++; if (!best || prod > best.prod) best = { c, prod }; }
  }
  return { runs, hits, best, rigMin: plant.clock };
}

const rows = [];
const twinRes = [];
for (let s = 1; s <= seeds; s++) {
  const plant = new SimulatedPlant(100 + s);
  const log = await runCampaign({ plant, twin: new Twin(), spec, rng: mulberry32(s), budget });
  const first = log.findIndex((r) => r.inSpec);
  const inSpec = log.filter((r) => r.inSpec);
  const best = inSpec.reduce((b, r) => (!b || r.measured.prod > b.measured.prod ? r : b), null);
  const errs = log.slice(1).map((r) => Math.abs(r.predBefore.X - r.measured.X_gc));
  twinRes.push({ first: first < 0 ? null : first + 1, best: best?.measured.prod ?? 0, rigMin: plant.clock, mae1: Math.abs(log[0].predBefore.X - log[0].measured.X_gc), maeLater: errs.reduce((a, b) => a + b, 0) / errs.length });
  for (const r of log) rows.push([s, r.n, r.cond.T, r.cond.tau, r.cond.ratio, r.cond.cat, r.flows.qA.toFixed(4), r.flows.qB.toFixed(4), r.flows.qC.toFixed(4), r.predBefore.X.toFixed(4), r.measured.X_gc.toFixed(4), r.measured.X_ir.toFixed(4), r.measured.etclRatio.toFixed(5), r.measured.prod.toFixed(1), r.inSpec].join(','));
}
const fact = [];
for (let s = 1; s <= Math.min(seeds, 5); s++) fact.push(await factorial(100 + s));

const ok = twinRes.filter((r) => r.first);
const summary = {
  spec,
  budget,
  seeds,
  twin: {
    campaigns_reaching_spec: `${ok.length}/${seeds}`,
    median_runs_to_first_in_spec: median(ok.map((r) => r.first)),
    median_best_productivity_mmol_h: Math.round(median(twinRes.map((r) => r.best))),
    median_rig_hours: +(median(twinRes.map((r) => r.rigMin)) / 60).toFixed(1),
    prediction_error_run1_pct: +(100 * median(twinRes.map((r) => r.mae1))).toFixed(1),
    prediction_error_after_calibration_pct: +(100 * median(twinRes.map((r) => r.maeLater))).toFixed(1),
  },
  factorial_81: {
    runs: fact[0].runs,
    median_in_spec_hits: median(fact.map((f) => f.hits)),
    median_best_productivity_mmol_h: Math.round(median(fact.map((f) => f.best?.prod ?? 0))),
    median_rig_hours: +(median(fact.map((f) => f.rigMin)) / 60).toFixed(1),
  },
};
mkdirSync('results', { recursive: true });
writeFileSync('results/campaigns.csv', ['seed,run,T_C,tau_min,ratio,cat_mol_pct,qA,qB,qC,twin_pred_X,gc_X,ir_X,etcl_ratio,etoac_mmol_h,in_spec', ...rows].join('\n'));
writeFileSync('results/summary.json', JSON.stringify(summary, null, 2));
console.log(JSON.stringify(summary, null, 2));
