// Runs a LabTwin campaign and publishes every pipeline event to a Kafka-compatible
// broker (Redpanda in docker-compose.yml) while the campaign runs.
// Usage: node scripts/stream_to_broker.mjs [--decisions 10] [--fault-rate 0.3] [--seed 7]
//          [--bootstrap localhost:19092] [--prefix ""] [--db results/broker_run.sqlite]
//          [--pace 50]   real-time mode: release events at 50 ms of wall time per rig minute,
//                        the way a physical rig would emit them (0 = as fast as simulated)
// Same seeds as `npm run pipeline`, so the events match results/events.jsonl.gz.
import { readFileSync, writeFileSync } from 'node:fs';
import { Kafka, logLevel } from 'kafkajs';
import initSqlJs from 'sql.js';
import { ProvenanceStore } from '../src/data/store.js';
import { LabPipeline } from '../src/pipeline/pipeline.js';
import { SimulatedPlant, FAULTS } from '../src/twin/plant.js';
import { Twin } from '../src/twin/twin.js';
import { mulberry32 } from '../src/twin/rng.js';
import { DEFAULT_SPEC } from '../src/twin/planner.js';

const args = Object.fromEntries(process.argv.slice(2).reduce((acc, a, i, all) => (a.startsWith('--') ? [...acc, [a.slice(2), all[i + 1]]] : acc), []));
const decisions = +(args.decisions ?? 10);
const faultRate = +(args['fault-rate'] ?? 0.3);
const seed = +(args.seed ?? 7);
const bootstrap = args.bootstrap ?? process.env.KAFKA_BOOTSTRAP ?? 'localhost:19092';
const prefix = args.prefix ?? '';
const dbPath = args.db ?? null;
const pace = +(args.pace ?? 0);

const layout = JSON.parse(readFileSync(new URL('../contracts/topics.json', import.meta.url)));
const kafka = new Kafka({ clientId: 'labtwin-rig', brokers: bootstrap.split(','), logLevel: logLevel.ERROR, retry: { retries: 8 } });

const admin = kafka.admin();
await admin.connect();
await admin.createTopics({
  waitForLeaders: true,
  topics: Object.entries(layout.topics).map(([name, t]) => ({
    topic: prefix + name,
    numPartitions: t.partitions,
    replicationFactor: 1,
    configEntries: [{ name: 'message.timestamp.type', value: layout.timestamp_type }],
  })),
});
await admin.disconnect();

// Idempotent producer: broker-side de-duplication of retries, ordering kept per partition.
const producer = kafka.producer({ idempotent: true, maxInFlightRequests: 1, allowAutoTopicCreation: false });
await producer.connect();

const SQL = await initSqlJs();
const store = new ProvenanceStore(SQL);
const pipeline = await new LabPipeline({ plant: new SimulatedPlant(seed), twin: new Twin(), store, rng: mulberry32(11), spec: DEFAULT_SPEC, seed }).init();

// The simulator computes a whole run in milliseconds. In real-time mode, events wait in
// a FIFO until their rig time comes round, and produced_at_ms is the release moment,
// i.e. when a real sensor would have emitted the reading.
let queue = [];
const pending = [];
let rig0 = null;
let wall0 = null;
pipeline.bus.subscribeAll((env) => (pace ? pending.push(env) : queue.push(env)));
function release() {
  const now = Date.now();
  while (pending.length) {
    const t = Date.parse(pending[0].event_time);
    if (rig0 === null) [rig0, wall0] = [t, now];
    if (wall0 + ((t - rig0) / 60000) * pace > now) break;
    queue.push({ ...pending.shift(), produced_at_ms: now });
  }
}
const sent = {};
const sendMs = [];
let chain = Promise.resolve();
function flush() {
  chain = chain.then(sendQueued); // one send in flight at a time keeps per-partition order
  return chain;
}
async function sendQueued() {
  if (pace) release();
  if (!queue.length) return;
  const batch = queue;
  queue = [];
  const byTopic = new Map();
  for (const env of batch) {
    if (!byTopic.has(env.topic)) byTopic.set(env.topic, []);
    byTopic.get(env.topic).push({ key: env.key, value: JSON.stringify(env) });
    sent[env.topic] = (sent[env.topic] ?? 0) + 1;
  }
  const t0 = performance.now();
  await producer.sendBatch({ acks: -1, topicMessages: [...byTopic].map(([t, messages]) => ({ topic: prefix + t, messages })) });
  sendMs.push(performance.now() - t0);
}

await flush();
const faultRng = mulberry32(seed + 99);
const faultNames = Object.keys(FAULTS);
const t0 = performance.now();
// Ship whatever has been produced every 10 ms. The pipeline yields to the event loop
// between stages (hashing raw files, the store), so telemetry leaves during a run,
// not only after it.
const ticker = setInterval(flush, 10);
for (let i = 0; i < decisions; i++) {
  const f = faultRng() < faultRate ? faultNames[Math.floor(faultRng() * faultNames.length)] : null;
  await pipeline.step({ faults: f ? { [f]: true } : {} });
  await flush();
}
if (pace) while (pending.length) await new Promise((r) => setTimeout(r, 10)); // drain in real time
clearInterval(ticker);
await flush();
await producer.disconnect();
if (dbPath) writeFileSync(dbPath, store.export());

const total = Object.values(sent).reduce((a, b) => a + b, 0);
const sorted = [...sendMs].sort((a, b) => a - b);
console.log(JSON.stringify({
  bootstrap, prefix, decisions, seed, pace_ms_per_rig_min: pace, events: total, by_topic: sent, seconds: +((performance.now() - t0) / 1000).toFixed(2),
  send_batch_ms_median: +sorted[Math.floor(sorted.length / 2)].toFixed(1), db: dbPath,
}));
