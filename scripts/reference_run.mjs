// The single-process reference: the same campaign the services run, in one process,
// written to a SQLite provenance store. Used to check that the distributed pipeline
// produces exactly the same science.
// Usage: node scripts/reference_run.mjs <seed> <decisions> <faultRate> <optimizer> <out.sqlite>
//        node scripts/reference_run.mjs manual '<conditions json>' <plant seed> <out.sqlite>
import { writeFileSync } from 'node:fs';
import initSqlJs from 'sql.js';
import { ProvenanceStore } from '../src/data/store.js';
import { LabPipeline } from '../src/pipeline/pipeline.js';
import { SimulatedPlant, FAULTS } from '../src/twin/plant.js';
import { Twin } from '../src/twin/twin.js';
import { mulberry32 } from '../src/twin/rng.js';
import { DEFAULT_SPEC } from '../src/twin/planner.js';
import { OPTIMIZERS } from '../src/optimizers/index.js';

const SQL = await initSqlJs();
if (process.argv[2] === 'manual') {
  const [, condJson, plantSeed, outPath] = process.argv.slice(2);
  const store = new ProvenanceStore(SQL);
  const p = await new LabPipeline({ plant: new SimulatedPlant(+plantSeed), twin: new Twin(), store, rng: mulberry32(11), spec: DEFAULT_SPEC, seed: +plantSeed }).init();
  await p.step({ cond: JSON.parse(condJson) });
  writeFileSync(outPath, store.export());
  console.log(JSON.stringify({ runs: store.stats().runs }));
  process.exit(0);
}
const [seed, decisions, faultRate, optimizer, out] = process.argv.slice(2);
const store = new ProvenanceStore(SQL);
const pipeline = await new LabPipeline({
  plant: new SimulatedPlant(+seed), twin: new Twin(), store, rng: mulberry32(11), spec: DEFAULT_SPEC, seed: +seed, optimizer: OPTIMIZERS[optimizer],
}).init();
const faultRng = mulberry32(+seed + 99);
const names = Object.keys(FAULTS);
for (let i = 0; i < +decisions; i++) {
  const f = faultRng() < +faultRate ? names[Math.floor(faultRng() * names.length)] : null;
  await pipeline.step({ faults: f ? { [f]: true } : {} });
}
writeFileSync(out, store.export());
console.log(JSON.stringify({ campaign_id: pipeline.campaignId, runs: store.stats().runs }));
