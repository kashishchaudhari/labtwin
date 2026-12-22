// Shared runtime for the pipeline services (rig, quality gate, planner).
//
// Each service is a deterministic function of the messages on its input topics.
// Exactly-once between services comes from Kafka transactions: a service's output
// messages and the input offsets they consumed are committed in one transaction, and
// every reader uses read_committed, so a crash can't leave half an output behind.
//
// State (the twin, the plant's random streams, half-assembled runs) lives in memory.
// On start, a service re-reads its inputs from the beginning: messages before its
// committed offsets rebuild state with outputs suppressed (they were published
// already), messages after them are processed live. A production system would add
// state snapshots so this replay doesn't grow without bound.
import { readFileSync } from 'node:fs';
import { promisify } from 'node:util';
import rdkafka from '@confluentinc/kafka-javascript';
import { EventBus } from '../src/pipeline/bus.js';

const { KafkaConsumer, Producer, AdminClient } = rdkafka;
const layout = JSON.parse(readFileSync(new URL('../contracts/topics.json', import.meta.url)));
export const TOPIC_LAYOUT = { ...layout.topics, ...layout.internal };

export function config() {
  return {
    bootstrap: process.env.KAFKA_BOOTSTRAP ?? 'localhost:19092',
    prefix: process.env.TOPIC_PREFIX ?? '',
    artifactDir: process.env.ARTIFACT_DIR ?? 'artifacts',
  };
}

export async function ensureTopics(bootstrap, prefix) {
  const admin = AdminClient.create({ 'bootstrap.servers': bootstrap });
  const create = promisify(admin.createTopic.bind(admin));
  for (const [name, t] of Object.entries(TOPIC_LAYOUT)) {
    try {
      await create({ topic: prefix + name, num_partitions: t.partitions, replication_factor: 1, config: { 'message.timestamp.type': layout.timestamp_type } });
    } catch (e) {
      if (e.code !== 36 && !/already/i.test(String(e.message))) throw e; // 36 = TOPIC_ALREADY_EXISTS
    }
  }
  admin.disconnect();
}

const once = (emitter, event) => new Promise((resolve, reject) => {
  emitter.once(event, resolve);
  emitter.once('event.error', reject);
});

/**
 * startService({ name, inputs, init, handle })
 *   handle(topic, env, { replay, caughtUp, state, bus, log }) -> truthy to publish what it put on `bus`
 * Return true only if at least one input the output depends on is live (not replayed),
 * otherwise the output was already committed before the restart.
 */
export async function startService({ name, inputs, init = () => ({}), handle }) {
  const { bootstrap, prefix } = config();
  const log = (...a) => console.log(`[${name}]`, ...a);
  const group = `${prefix}labtwin-${name}`;
  await ensureTopics(bootstrap, prefix);

  // Producer first: initTransactions fences a zombie instance with the same id and
  // aborts its open transaction. Until that happens, the broker holds back this group's
  // committed offsets (they may be part of the zombie's transaction).
  const producer = new Producer({ 'bootstrap.servers': bootstrap, 'transactional.id': `${prefix}labtwin-${name}-tx`, 'enable.idempotence': true, 'linger.ms': 0 });
  producer.connect();
  await once(producer, 'ready');
  const tx = {
    init: promisify(producer.initTransactions.bind(producer)),
    begin: promisify(producer.beginTransaction.bind(producer)),
    offsets: promisify(producer.sendOffsetsToTransaction.bind(producer)),
    commit: promisify(producer.commitTransaction.bind(producer)),
    abort: promisify(producer.abortTransaction.bind(producer)),
  };
  await tx.init(30000);


  // librdkafka (via @confluentinc/kafka-javascript) for transactions and read_committed.
  const consumer = new KafkaConsumer({
    'bootstrap.servers': bootstrap, 'group.id': group, 'enable.auto.commit': false,
    'isolation.level': 'read_committed', 'fetch.wait.max.ms': 20,
  }, {});
  consumer.connect();
  await once(consumer, 'ready');
  const metadata = await promisify(consumer.getMetadata.bind(consumer))({ timeout: 10000 });
  const parts = metadata.topics.filter((t) => inputs.includes(t.name.slice(prefix.length)) && t.name.startsWith(prefix))
    .flatMap((t) => t.partitions.map((p) => ({ topic: t.name, partition: p.id })));
  const committedList = await promisify(consumer.committed.bind(consumer))(parts, 30000);
  const committed = {};
  for (const c of committedList) committed[`${c.topic}:${c.partition}`] = c.offset >= 0 ? c.offset : 0;
  // Read everything from the start; progress is recorded only by transactional offset commits.
  consumer.assign(parts.map((p) => ({ ...p, offset: 0 })));
  consumer.setDefaultConsumeTimeout(25); // return what has arrived instead of waiting for a full batch
  log(`replaying inputs up to committed offsets ${JSON.stringify(committed)}, then live`);

  const bus = new EventBus();
  let out = [];
  bus.subscribeAll((env) => out.push(env));
  const state = init();
  const consumed = {};
  const stats = { replayed: 0, live: 0, transactions: 0 };
  const consume = promisify(consumer.consume.bind(consumer));
  let stopping = false;

  async function onMessage(m) {
    const k = `${m.topic}:${m.partition}`;
    const replay = m.offset < (committed[k] ?? 0);
    const env = JSON.parse(m.value.toString());
    if (process.env.LABTWIN_DEBUG) log(`${replay ? 'replay' : 'live'} ${k}@${m.offset} ${env.key}`);
    out = [];
    consumed[k] = m.offset + 1;
    // caught up = every input partition has been re-read up to its committed offset, so
    // in-memory state now reflects everything this service had already acted on
    const caughtUp = Object.entries(committed).every(([p, c]) => (consumed[p] ?? 0) >= c);
    const publish = await handle(m.topic.slice(prefix.length), env, { replay, caughtUp, state, bus, log });
    replay ? stats.replayed++ : stats.live++;
    if (!publish || !out.length) return;
    await tx.begin();
    try {
      for (const e of out) producer.produce(prefix + e.topic, null, Buffer.from(JSON.stringify(e)), e.key);
      const offsets = Object.entries(consumed).map(([key, offset]) => {
        const i = key.lastIndexOf(':');
        return { topic: key.slice(0, i), partition: +key.slice(i + 1), offset };
      });
      await tx.offsets(offsets, consumer, 30000);
      await tx.commit(30000);
      stats.transactions++;
    } catch (err) {
      await tx.abort(30000).catch(() => {});
      throw err;
    }
  }

  const stop = (sig) => {
    log(`${sig}: stopping (${JSON.stringify(stats)})`);
    stopping = true;
  };
  process.on('SIGTERM', () => stop('SIGTERM'));
  process.on('SIGINT', () => stop('SIGINT'));
  log('running');
  while (!stopping) {
    const msgs = await consume(500);
    for (const m of msgs) await onMessage(m);
    if (!msgs.length) await new Promise((r) => setTimeout(r, 10));
  }
  consumer.disconnect();
  producer.disconnect();
  setTimeout(() => process.exit(0), 500);
}
