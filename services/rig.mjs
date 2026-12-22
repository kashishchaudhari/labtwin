// Rig service: runs each requested command on the (simulated) rig and streams what
// its sensors and instruments produce. Swap SimulatedPlant for a HardwarePlant to
// drive real pumps.   in: lab.run_request   out: rig.telemetry, rig.raw (lab.run when the interlock refuses)
import { startService } from './runtime.mjs';
import { SimulatedPlant } from '../src/twin/plant.js';
import { validateJob } from '../src/safety/envelope.js';

await startService({
  name: 'rig',
  inputs: ['lab.run_request'],
  init: () => ({ plants: new Map() }),
  async handle(topic, env, { replay, state, bus }) {
    const p = env.payload;
    // Interlock: the rig re-checks every command against the safety envelope itself, so
    // a planner bug or a message that bypassed the API still can't run unsafe conditions.
    const safety = validateJob({ conditions: p.conditions, reagents: p.reagents ?? undefined });
    if (!safety.ok) {
      bus.publish('lab.run', p.run_id, env.event_time, {
        run_id: p.run_id, campaign_id: p.campaign_id, decision_id: p.decision_id, attempt: p.attempt, status: 'rejected',
        injected_fault: p.fault ?? null, steady_at_min: null, calibration_id: null,
        detail: safety.violations.map((v) => `${v.code}: ${v.message}`).join('; '),
      });
      return !replay;
    }
    if (!state.plants.has(p.campaign_id)) state.plants.set(p.campaign_id, new SimulatedPlant(p.seed));
    const res = await state.plants.get(p.campaign_id).run(p.conditions, { faults: p.fault ? { [p.fault]: true } : {} });
    const at = (m) => new Date(p.epoch_ms + m * 60000).toISOString();
    res.telemetry.forEach((e, i) =>
      bus.publish('rig.telemetry', p.run_id, at(res.startClock + e.t), { seq: i, t_min: e.t, channel: e.channel, value: e.value }),
    );
    bus.publish('rig.raw', p.run_id, at(res.rigMinutes), {
      ...p, // ids, conditions, fault, epoch
      flows_set: res.flowsSet, ir: res.ir, gc: res.gc, t_ss: res.t_ss,
      start_clock: res.startClock, rig_minutes: res.rigMinutes, telemetry_count: res.telemetry.length,
    });
    return !replay;
  },
});
