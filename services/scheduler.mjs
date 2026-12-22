// Scheduler service: one physical rig, many tenants. Queues every requested run,
// dispatches one at a time, and takes tenants in turn (round robin; first come, first
// served within a tenant) so one tenant's long campaign can't starve another's job.
//   in: lab.run_request, rig.dispatch (its own decisions, read back), rig.raw, lab.run
//   out: rig.dispatch, lab.state (requested -> scheduled)
import { startService } from './runtime.mjs';
import { transition } from '../src/orchestration/state.js';

function pick(state) {
  const tenants = [...new Set([...state.pending.values()].map((r) => r.tenant ?? 'dev'))].sort();
  if (!tenants.length) return null;
  const after = tenants.find((t) => t > state.lastTenant) ?? tenants[0]; // next tenant after the last one served
  for (const r of state.pending.values()) if ((r.tenant ?? 'dev') === after) return r; // Map keeps arrival order
  return null;
}

await startService({
  name: 'scheduler',
  inputs: ['lab.run_request', 'rig.dispatch', 'rig.raw', 'lab.run'],
  init: () => ({ pending: new Map(), dispatched: new Set(), done: new Set(), inFlight: null, lastTenant: '', seq: 0 }),
  async handle(topic, env, { caughtUp, state, bus }) {
    const p = env.payload;
    if (topic === 'lab.run_request') {
      if (!state.dispatched.has(p.run_id)) state.pending.set(p.run_id, { ...p, queued_at_ms: env.produced_at_ms });
    } else if (topic === 'rig.dispatch') {
      // our own decision, read back: the authoritative record of what went to the rig
      state.pending.delete(p.run_id);
      state.dispatched.add(p.run_id);
      state.lastTenant = p.tenant ?? 'dev';
      state.seq = Math.max(state.seq, p.dispatch_seq);
      if (!state.done.has(p.run_id)) state.inFlight = p.run_id;
    } else if (topic === 'rig.raw' || (topic === 'lab.run' && p.status === 'rejected' && !p.calibration_id)) {
      state.done.add(env.key); // the rig is free again
      if (state.inFlight === env.key) state.inFlight = null;
    }
    // Decide only once state is rebuilt, and only when the rig is idle.
    if (!caughtUp || state.inFlight) return false;
    const next = pick(state);
    if (!next) return false;
    state.inFlight = next.run_id;
    state.pending.delete(next.run_id);
    state.lastTenant = next.tenant ?? 'dev';
    const waitMs = Date.now() - next.queued_at_ms;
    const dispatch = { ...next, dispatch_seq: ++state.seq, queue_wait_ms: waitMs, queue_depth: state.pending.size };
    delete dispatch.queued_at_ms;
    bus.publish('rig.dispatch', next.run_id, env.event_time, dispatch);
    transition(bus, { entity: 'run', id: next.run_id, from: 'requested', to: 'scheduled', campaignId: next.campaign_id, tenant: next.tenant ?? null,
      eventTime: env.event_time, extra: { queue_wait_ms: waitMs, dispatch_seq: dispatch.dispatch_seq } });
    return true;
  },
});
