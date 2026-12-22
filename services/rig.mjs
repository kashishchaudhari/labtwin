// Rig service: executes the run the scheduler dispatches on the (simulated) rig and
// streams what its sensors, devices and instruments produce. Swap SimulatedPlant for a
// HardwarePlant to drive real pumps.
//   in: rig.dispatch
//   out: rig.telemetry, rig.device, rig.spectrum (FTIR, 4 spectra per telemetry tick),
//        rig.chromatogram (GC, with its own clock), rig.raw, lab.state (scheduled -> running -> measured | rejected),
//        lab.run (only when the interlock refuses a command)
import { startService } from './runtime.mjs';
import { SimulatedPlant } from '../src/twin/plant.js';
import { validateJob } from '../src/safety/envelope.js';
import { transition } from '../src/orchestration/state.js';
import { spectralFrames, chromatogram } from '../src/twin/spectra.js';

// Commanded device states over a run: what the control software told each device to do.
function deviceLog(res, cond) {
  const s = res.flowsSet;
  const end = res.t_ss + 0.5;
  return [
    { t: 0, device: 'heater', state: 'on', setpoint: cond.T, unit: 'degC' },
    { t: 0, device: 'bpr', state: 'set', setpoint: 6.895, unit: 'bar(g)' },
    { t: 0, device: 'pump_A', state: 'running', setpoint: s.qA, unit: 'mL/min' },
    { t: 0, device: 'pump_B', state: 'running', setpoint: s.qB, unit: 'mL/min' },
    { t: 0, device: 'pump_C', state: s.qC > 0 ? 'running' : 'stopped', setpoint: s.qC, unit: 'mL/min' },
    { t: 0, device: 'diverter_valve', state: 'waste', setpoint: null, unit: null },
    { t: 0, device: 'sample_valve', state: 'load', setpoint: null, unit: null },
    { t: res.t_ss, device: 'diverter_valve', state: 'collect', setpoint: null, unit: null },
    { t: res.t_ss, device: 'sample_valve', state: 'inject', setpoint: null, unit: null },
    { t: res.t_ss + 0.1, device: 'sample_valve', state: 'load', setpoint: null, unit: null },
    { t: end, device: 'diverter_valve', state: 'waste', setpoint: null, unit: null },
  ];
}

await startService({
  name: 'rig',
  inputs: ['rig.dispatch'],
  init: () => ({ plants: new Map(), executed: new Set() }),
  async handle(topic, env, { replay, state, bus }) {
    const p = env.payload;
    if (state.executed.has(p.run_id)) return false; // never run the same command twice
    state.executed.add(p.run_id);
    const at = (m) => new Date(p.epoch_ms + m * 60000).toISOString();
    const st = { entity: 'run', id: p.run_id, campaignId: p.campaign_id, tenant: p.tenant ?? null };

    // Interlock: the rig re-checks every command against the safety envelope itself, so
    // a planner bug or a message that bypassed the API still can't run unsafe conditions.
    const safety = validateJob({ conditions: p.conditions, reagents: p.reagents ?? undefined });
    if (!safety.ok) {
      const detail = safety.violations.map((v) => `${v.code}: ${v.message}`).join('; ');
      transition(bus, { ...st, from: 'scheduled', to: 'rejected', eventTime: env.event_time, reason: detail });
      bus.publish('lab.run', p.run_id, env.event_time, {
        run_id: p.run_id, campaign_id: p.campaign_id, decision_id: p.decision_id, attempt: p.attempt, status: 'rejected',
        injected_fault: p.fault ?? null, steady_at_min: null, calibration_id: null, detail,
      });
      return !replay;
    }

    if (!state.plants.has(p.campaign_id)) state.plants.set(p.campaign_id, new SimulatedPlant(p.seed));
    const clock0 = state.plants.get(p.campaign_id).clock;
    transition(bus, { ...st, from: 'scheduled', to: 'running', eventTime: at(clock0) });
    const res = await state.plants.get(p.campaign_id).run(p.conditions, { faults: p.fault ? { [p.fault]: true } : {} });
    for (const d of deviceLog(res, p.conditions)) {
      bus.publish('rig.device', p.run_id, at(res.startClock + d.t), { run_id: p.run_id, device: d.device, state: d.state, setpoint: d.setpoint, unit: d.unit, t_min: d.t });
    }
    res.telemetry.forEach((e, i) =>
      bus.publish('rig.telemetry', p.run_id, at(res.startClock + e.t), { seq: i, t_min: e.t, channel: e.channel, value: e.value }),
    );
    const frames = spectralFrames(res, { runId: p.run_id, fault: p.fault ?? null });
    for (const f of frames) bus.publish('rig.spectrum', p.run_id, at(res.startClock + f.t_min), f);
    const chrom = chromatogram(res, { runId: p.run_id, startIso: at(res.startClock) });
    bus.publish('rig.chromatogram', p.run_id, at(res.startClock + chrom.completed_at_min), chrom);
    bus.publish('rig.raw', p.run_id, at(res.rigMinutes), {
      ...p, // ids, conditions, fault, epoch, tenant
      flows_set: res.flowsSet, ir: res.ir, t_ss: res.t_ss, start_clock: res.startClock, rig_minutes: res.rigMinutes,
      telemetry_count: res.telemetry.length, spectrum_count: frames.length,
    });
    transition(bus, { ...st, from: 'running', to: 'measured', eventTime: at(res.rigMinutes) });
    return !replay;
  },
});
