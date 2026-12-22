// Scale-test data: many campaigns streamed straight into a gzipped JSON Lines event
// log, the way a rig fleet would feed the lakehouse. Uses the real pipeline (quality
// gate, provenance, faults) with model fitting switched off for speed.
// Usage: node scripts/generate_events.mjs [targetTelemetryRows=1000000] [out=/tmp/labtwin_events.jsonl.gz]
import { createWriteStream } from 'node:fs';
import { createGzip } from 'node:zlib';
import initSqlJs from 'sql.js';
import { ProvenanceStore } from '../src/data/store.js';
import { LabPipeline } from '../src/pipeline/pipeline.js';
import { SimulatedPlant, FAULTS } from '../src/twin/plant.js';
import { Twin } from '../src/twin/twin.js';
import { mulberry32 } from '../src/twin/rng.js';
import { DEFAULT_SPEC } from '../src/twin/planner.js';
import { OPTIMIZERS } from '../src/optimizers/index.js';

const target = +(process.argv[2] || 1_000_000);
const out = process.argv[3] || '/tmp/labtwin_events.jsonl.gz';
const gz = createGzip();
const file = createWriteStream(out);
gz.pipe(file);

const SQL = await initSqlJs();
const faults = Object.keys(FAULTS);
let telemetry = 0, events = 0, campaigns = 0, runs = 0;
const t0 = Date.now();
while (telemetry < target) {
  const seed = 1000 + campaigns;
  const store = new ProvenanceStore(SQL);
  const p = await new LabPipeline({
    plant: new SimulatedPlant(seed), twin: new Twin(), store, rng: mulberry32(seed), spec: DEFAULT_SPEC, seed,
    learn: false, optimizer: OPTIMIZERS.random, epochMs: Date.UTC(2027, 0, 4, 9, 0, 0) + campaigns * 86_400_000,
  }).init();
  p.log.retain = false;
  p.log.onLine((line) => {
    events++;
    if (line.includes('"rig.telemetry"')) telemetry++;
    if (!gz.write(line + '\n')) {
      // backpressure is handled by the stream buffer; fine for a batch generator
    }
  });
  const fr = mulberry32(seed + 5);
  for (let d = 0; d < 25; d++) {
    const f = fr() < 0.1 ? faults[Math.floor(fr() * faults.length)] : null;
    // random feasible conditions every time (with learn: false the pipeline would otherwise
    // repeat the standard first run), so the data also works as a training set
    const plan = OPTIMIZERS.random.propose({ twin: p.twin, spec: DEFAULT_SPEC, rng: p.rng });
    runs += (await p.step({ cond: plan.cond, faults: f ? { [f]: true } : {} })).length;
  }
  campaigns++;
  if (campaigns % 20 === 0) console.log(`${campaigns} campaigns, ${runs} runs, ${telemetry.toLocaleString()} telemetry rows`);
}
gz.end();
await new Promise((r) => file.on('finish', r));
console.log(JSON.stringify({ out, campaigns, runs, events, telemetry, seconds: (Date.now() - t0) / 1000 }));
