// Minimal in-process event bus with Kafka-style envelopes (topic, key, offset,
// event time, ingest time). The pipeline only talks to this interface, so a real
// broker (Kafka, Redpanda, MQTT) can replace it without touching the processors.

export class EventBus {
  constructor() {
    this.subs = new Map();
    this.offsets = new Map();
    this.published = 0;
  }

  subscribe(topic, fn) {
    if (!this.subs.has(topic)) this.subs.set(topic, []);
    this.subs.get(topic).push(fn);
    return () => this.subs.set(topic, this.subs.get(topic).filter((f) => f !== fn));
  }

  publish(topic, key, eventTime, payload) {
    const offset = (this.offsets.get(topic) ?? 0) + 1;
    this.offsets.set(topic, offset);
    this.published++;
    const env = { topic, key, offset, event_time: eventTime, ingest_ms: performance.now(), payload };
    for (const fn of this.subs.get(topic) ?? []) fn(env);
    return env;
  }
}

export const TOPICS = {
  telemetry: 'rig.telemetry', // sensor readings while a run settles
  steady: 'rig.steady', // steady state detected -> GC sample is taken
  instrument: 'rig.instrument', // raw IR / GC files
  measurement: 'lab.measurement', // validated, processed result
  decision: 'lab.decision', // next experiment chosen
};
