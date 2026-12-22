// Planner service: owns each campaign's twin and optimizer. Starts campaigns, learns
// from runs that passed the gate, decides the next experiment, and asks for one retry
// when a run is quarantined.
//   in: lab.campaign, lab.run, rig.raw, rig.chromatogram
//   out: lab.decision, lab.command, lab.run_request, lab.campaign_status, lab.state
import { startService } from './runtime.mjs';
import { sha256, stableJson } from '../src/data/hash.js';
import { flowsFromConditions } from '../src/twin/chemistry.js';
import { FAULTS } from '../src/twin/plant.js';
import { Twin } from '../src/twin/twin.js';
import { mulberry32 } from '../src/twin/rng.js';
import { DEFAULT_SPEC, START } from '../src/twin/planner.js';
import { OPTIMIZERS } from '../src/optimizers/index.js';
import { validateJob, STANDARD_REAGENTS } from '../src/safety/envelope.js';
import { transition } from '../src/orchestration/state.js';

const EPOCH_MS = Date.UTC(2027, 0, 4, 9, 0, 0); // same rig clock origin as the browser pipeline
const FAULT_NAMES = Object.keys(FAULTS);

function decide(c, bus) {
  let fault = null;
  let plan;
  if (c.manual) {
    plan = { cond: c.manual, reason: 'Manual job (validated by the API)' };
  } else {
    // same random streams, in the same order, as scripts/pipeline.mjs
    fault = c.faultRng() < c.faultRate ? FAULT_NAMES[Math.floor(c.faultRng() * FAULT_NAMES.length)] : null;
    plan = c.nextPlan ?? (c.twin.history.length ? c.optimizer.propose({ twin: c.twin, spec: c.spec, rng: c.rng }) : { cond: { ...START }, reason: 'Starting point (standard first run)' });
  }
  c.nextPlan = null;
  // Defense in depth: the planner never commands a run outside the safety envelope.
  const safety = validateJob({ conditions: plan.cond, reagents: c.reagents });
  if (!safety.ok) {
    c.done = true;
    status(c, 'rejected', bus, `planner refused unsafe conditions: ${safety.violations.map((v) => v.code).join(', ')}`);
    return;
  }
  const seq = ++c.decisionSeq;
  const decisionId = `${c.id}-d${String(seq).padStart(3, '0')}`;
  const pred = c.twin.predict(plan.cond);
  const flows = flowsFromConditions(plan.cond);
  const at = new Date(EPOCH_MS + c.clock * 60000).toISOString();
  bus.publish('lab.decision', decisionId, at, {
    campaign_id: c.id, decision_id: decisionId, seq, optimizer: c.manual ? 'manual' : c.optimizer.id, reason: plan.reason,
    conditions: plan.cond, predicted_conversion: pred.X, predicted_etcl_ratio: pred.etclRatio,
  });
  const commandId = `${decisionId}-cmd`;
  bus.publish('lab.command', decisionId, at, {
    command_id: commandId, decision_id: decisionId, q_a_ml_min: flows.qA, q_b_ml_min: flows.qB, q_c_ml_min: flows.qC, t_set_c: plan.cond.T,
  });
  c.current = { decisionId, commandId, cond: plan.cond, fault };
  requestRun(c, 1, bus);
}

function requestRun(c, attempt, bus) {
  const { decisionId, commandId, cond, fault } = c.current;
  const runId = `${decisionId}-a${attempt}`;
  const at = new Date(EPOCH_MS + c.clock * 60000).toISOString();
  transition(bus, { entity: 'run', id: runId, from: 'none', to: 'requested', campaignId: c.id, tenant: c.tenant, eventTime: at, extra: { attempt } });
  bus.publish('lab.run_request', runId, at, {
    campaign_id: c.id, seed: c.seed, epoch_ms: EPOCH_MS, decision_id: decisionId, command_id: commandId,
    run_id: runId, attempt, conditions: cond, fault: attempt === 1 ? fault : null, reagents: c.reagents, tenant: c.tenant,
  });
}

function status(c, s, bus, detail = null) {
  const at = new Date(EPOCH_MS + c.clock * 60000).toISOString();
  c.state = transition(bus, { entity: 'campaign', id: c.id, from: c.state, to: s, campaignId: c.id, tenant: c.tenant, eventTime: at, reason: detail });
  bus.publish('lab.campaign_status', c.id, at, { campaign_id: c.id, status: s, decisions_done: c.decisionSeq, runs: c.runs, detail });
}

await startService({
  name: 'planner',
  inputs: ['lab.campaign', 'lab.run', 'rig.raw', 'rig.chromatogram'],
  init: () => ({ campaigns: new Map(), pending: new Map() }),
  async handle(topic, env, { replay, state, bus, log }) {
    const p = env.payload;
    if (topic === 'lab.campaign') {
      const manual = p.kind === 'manual';
      const id = manual ? p.campaign_id : `lt-${p.seed}-${(await sha256(stableJson(DEFAULT_SPEC))).slice(0, 8)}`;
      if (state.campaigns.has(id) || id !== p.campaign_id || !OPTIMIZERS[p.optimizer] || (manual && !/^job[0-9a-f]+$/.test(id))) {
        log(`rejected campaign request ${p.campaign_id}`);
        bus.publish('lab.campaign_status', p.campaign_id, env.event_time, {
          campaign_id: p.campaign_id, status: 'rejected', decisions_done: 0, runs: 0,
          detail: state.campaigns.has(id) ? 'campaign already exists' : 'invalid request',
        });
        return !replay;
      }
      const c = {
        id, seed: p.seed, spec: DEFAULT_SPEC, decisions: manual ? 1 : p.decisions, faultRate: manual ? 0 : p.fault_rate, optimizer: OPTIMIZERS[p.optimizer],
        manual: manual ? p.conditions : null, reagents: p.reagents ?? STANDARD_REAGENTS, tenant: p.tenant ?? null, done: false, state: 'none',
        twin: new Twin(), rng: mulberry32(11), faultRng: mulberry32(p.seed + 99), decisionSeq: 0, runs: 0, clock: 0, nextPlan: null, current: null,
      };
      state.campaigns.set(id, c);
      c.state = transition(bus, { entity: 'campaign', id, from: 'none', to: 'queued', campaignId: id, tenant: c.tenant, eventTime: env.event_time });
      status(c, 'running', bus);
      decide(c, bus);
      return !replay;
    }

    // the verdict (lab.run), the run record (rig.raw) and the GC result (rig.chromatogram)
    // can arrive in any order
    const item = state.pending.get(env.key) ?? { run: null, raw: null, chrom: null, live: false };
    state.pending.set(env.key, item);
    item.live ||= !replay;
    if (topic === 'lab.run') item.run = p;
    else if (topic === 'rig.chromatogram') item.chrom = p;
    else item.raw = p;
    const interlocked = item.run?.status === 'rejected'; // the rig refused it: no data will come
    if (!item.run || ((!item.raw || !item.chrom) && !interlocked)) return false;
    state.pending.delete(env.key);

    const c = state.campaigns.get(item.run.campaign_id);
    if (!c || c.done) return false;
    c.runs++;
    if (interlocked) {
      c.done = true;
      status(c, 'rejected', bus, `rig interlock: ${item.run.detail}`);
      return item.live;
    }
    c.clock = item.raw.rig_minutes;
    const accepted = item.run.status === 'accepted';
    if (accepted) {
      const r = item.raw;
      const g = item.chrom;
      c.twin.add({ cond: r.conditions, flowsSet: r.flows_set, ir: r.ir, gc: { areas: g.areas, trace: g.trace, quant: g.quant }, t_ss: r.t_ss, startClock: r.start_clock, rigMinutes: r.rig_minutes });
      c.twin.calibrate();
      c.nextPlan = c.optimizer.propose({ twin: c.twin, spec: c.spec, rng: c.rng });
    }
    if (!accepted && item.run.attempt === 1) requestRun(c, 2, bus); // one retry, without the injected fault
    else if (c.decisionSeq < c.decisions) decide(c, bus);
    else {
      c.done = true;
      status(c, 'completed', bus);
    }
    return item.live;
  },
});
