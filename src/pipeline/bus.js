// Minimal in-process event bus with Kafka-style envelopes (topic, key, offset,
// event time, ingest time). The browser demo uses it as is; scripts/stream_to_broker.mjs
// subscribes to it and forwards every envelope to a real Kafka-compatible broker.

export class EventBus {
  constructor() {
    this.subs = new Map();
    this.all = [];
    this.offsets = new Map();
    this.published = 0;
  }

  subscribe(topic, fn) {
    if (!this.subs.has(topic)) this.subs.set(topic, []);
    this.subs.get(topic).push(fn);
    return () => this.subs.set(topic, this.subs.get(topic).filter((f) => f !== fn));
  }

  subscribeAll(fn) {
    this.all.push(fn);
  }

  publish(topic, key, eventTime, payload) {
    const offset = (this.offsets.get(topic) ?? 0) + 1;
    this.offsets.set(topic, offset);
    this.published++;
    const env = { topic, key, offset, event_time: eventTime, produced_at_ms: Date.now(), payload };
    for (const fn of this.subs.get(topic) ?? []) fn(env);
    for (const fn of this.all) fn(env);
    return env;
  }
}

export const TOPICS = {
  telemetry: 'rig.telemetry', // sensor readings while a run settles
  steady: 'rig.steady', // steady state detected -> GC sample is taken
  instrument: 'rig.instrument', // raw IR / GC files
  measurement: 'lab.measurement', // validated, processed result
  decision: 'lab.decision', // next experiment chosen
  command: 'lab.command', // what the rig was told
  quality: 'lab.quality', // quality-gate verdict and every check
  run: 'lab.run', // one physical attempt finished (accepted or quarantined)
};

// Append-only event log: every envelope on every topic as one JSON line, in publish
// order. This is the hand-off to the Python lakehouse (lakehouse/), the same role a
// Kafka topic dump or a log-shipping agent plays in production.
export class EventLog {
  constructor(bus, { retain = true } = {}) {
    this.retain = retain;
    this.lines = [];
    this.count = 0;
    this.listeners = [];
    bus.subscribeAll((env) => {
      const line = JSON.stringify(env);
      this.count++;
      if (this.retain) this.lines.push(line);
      for (const fn of this.listeners) fn(line);
    });
  }
  onLine(fn) {
    this.listeners.push(fn);
  }
  toJSONL() {
    return this.lines.length ? this.lines.join('\n') + '\n' : '';
  }
}
