// The closed-loop data pipeline:
//   decide -> command -> rig streams telemetry -> stream processor (validate, de-spike,
//   detect steady state) -> raw files stored content-addressed -> quality checks
//   -> accepted: twin learns, next decision precomputed | quarantined: retried
// Every hop is written to the provenance store, and every stage is timed.

import { EventBus, TOPICS } from './bus.js';
import { validateEvent, findSpikes, detectSteadyState, runChecks, THRESHOLDS } from './quality.js';
import { irToJcamp, gcTraceToCsv, gcPeakTable } from '../data/exports.js';
import { sha256, stableJson } from '../data/hash.js';
import { flowsFromConditions, REACTOR } from '../twin/chemistry.js';
import { IR_BANDS, GC } from '../twin/instruments.js';
import { meetsSpec, START } from '../twin/planner.js';
import { OPTIMIZERS } from '../optimizers/index.js';

export const MODEL_VERSION = 'esterification-pfr/0.3';
export const APP_VERSION = '0.3.0';

// Instrument and pump setup recorded with every run (content-addressed in the store)
export const CALIBRATION = {
  ftir: { method: 'classical least squares, carbonyl region', bands: IR_BANDS, axis_cm1: [1600, 1850, 2] },
  gc: {
    method: 'FID, internal standard',
    internal_standard: 'chlorobenzene',
    is_conc_M: GC.is_conc,
    dilution: GC.dilution,
    peaks: Object.fromEntries(Object.entries(GC.peaks).map(([k, p]) => [k, { rt_min: p.rt, response_factor: p.rf }])),
  },
  pumps: { model: 'VICI M6 x3', correction: 'none (factory calibration)' },
  reactor: { volume_mL: REACTOR.volume_mL, bpr_psi: REACTOR.bpr_psi },
  quality_thresholds: THRESHOLDS,
};

const now = () => performance.now();

class RunStream {
  constructor(tau) {
    this.tau = tau;
    this.events = [];
    this.invalid = [];
    this.byChannel = {};
  }
  ingest(env) {
    const e = env.payload;
    const err = validateEvent(e);
    if (err) this.invalid.push(err);
    this.events.push(e);
    (this.byChannel[e.channel] ??= []).push({ t: e.t, value: e.value });
  }
  finish() {
    const ir = this.byChannel.ir_conversion ?? [];
    const irSpikes = findSpikes(ir, THRESHOLDS.spikeIr);
    const pSpikes = findSpikes(this.byChannel.P_bar ?? [], THRESHOLDS.spikeP);
    this.spikes = [...new Set([...irSpikes, ...pSpikes])];
    this.steadyAt = detectSteadyState(ir, this.tau, irSpikes);
    return { count: this.events.length, invalid: this.invalid, byChannel: this.byChannel, spikes: this.spikes, steadyAt: this.steadyAt };
  }
}

export class LabPipeline {
  constructor({ plant, twin, store, rng, spec, seed, learn = true, optimizer = OPTIMIZERS.twin }) {
    Object.assign(this, { plant, twin, store, rng, spec, seed, learn });
    this._optimizer = optimizer;
    this.bus = new EventBus();
    this.decisionSeq = 0;
    this.attemptSeq = 0;
    this.nextPlan = null;
  }

  async init() {
    this.campaignId = `lt-${this.seed}-${(await sha256(stableJson(this.spec))).slice(0, 8)}`;
    this.store.createCampaign({ id: this.campaignId, seed: this.seed, spec: this.spec, modelVersion: MODEL_VERSION, appVersion: APP_VERSION });
    this.calibrationId = await this.store.recordCalibration(CALIBRATION);
    return this;
  }

  get optimizer() {
    return this._optimizer;
  }
  set optimizer(o) {
    if (o !== this._optimizer) this.nextPlan = null; // a plan from the old optimizer no longer applies
    this._optimizer = o;
  }

  propose() {
    return this._optimizer.propose({ twin: this.twin, spec: this.spec, rng: this.rng });
  }

  plan(cond) {
    if (cond) return { cond, reason: 'Manual conditions' };
    if (this.nextPlan) return this.nextPlan;
    if (!this.twin.history.length) return { cond: { ...START }, reason: 'Starting point (standard first run)' };
    return this.propose();
  }

  /** One decision, run on the rig, retried once if its data fails quality checks. */
  async step({ cond = null, faults = {} } = {}) {
    const plan = this.plan(cond);
    this.nextPlan = null;
    const seq = ++this.decisionSeq;
    const decisionId = `${this.campaignId}-d${String(seq).padStart(3, '0')}`;
    const predBefore = this.twin.predict(plan.cond);
    this.store.recordDecision({
      id: decisionId, campaignId: this.campaignId, seq, optimizer: cond ? 'manual' : this._optimizer.id,
      reason: plan.reason, cond: plan.cond, pred: predBefore,
      twinParams: { ...this.twin.describe(), ...(plan.diagnostics ? { optimizer_diagnostics: plan.diagnostics } : {}) },
    });
    const flows = flowsFromConditions(plan.cond);
    const commandId = `${decisionId}-cmd`;
    this.store.recordCommand({ id: commandId, decisionId, flows, T: plan.cond.T });

    const attempts = [];
    for (let attempt = 1; attempt <= 2; attempt++) {
      const fault = attempt === 1 ? Object.keys(faults).find((k) => faults[k]) ?? null : null;
      const runId = `${decisionId}-a${attempt}`;
      const t = {};
      this.store.startRun({ id: runId, campaignId: this.campaignId, decisionId, commandId, calibrationId: this.calibrationId, attempt, fault, rigMin: this.plant.clock });
      const res = await this.plant.run(plan.cond, { faults: fault ? { [fault]: true } : {} });

      // 1. stream telemetry through the bus into the run's stream processor
      let t0 = now();
      const proc = new RunStream(plan.cond.tau);
      const unsub = this.bus.subscribe(TOPICS.telemetry, (env) => env.key === runId && proc.ingest(env));
      res.telemetry.forEach((e, i) => this.bus.publish(TOPICS.telemetry, runId, res.startClock + e.t, { ...e, seq: i }));
      unsub();
      const stream = proc.finish();
      this.bus.publish(TOPICS.steady, runId, res.startClock + (stream.steadyAt ?? 0), { steadyAt: stream.steadyAt });
      t.stream = now() - t0;

      // 2. raw instrument files, content-addressed
      t0 = now();
      const irHash = await this.store.putArtifact(runId, 'ir_spectrum', 'chemical/x-jcamp-dx', irToJcamp(res.ir.spectrum, { runId, cond: plan.cond }));
      const gcHash = await this.store.putArtifact(runId, 'gc_chromatogram', 'text/csv', gcTraceToCsv(res.gc.trace));
      const peakHash = await this.store.putArtifact(runId, 'gc_peak_table', 'application/json', gcPeakTable(res.gc.areas));
      this.store.insertTelemetry(runId, proc.events);
      this.bus.publish(TOPICS.instrument, runId, res.rigMinutes, { irHash, gcHash, peakHash });
      t.persist = now() - t0;

      // 3. quality gate
      t0 = now();
      const q = runChecks({ cond: plan.cond, flowsSet: flows, stream, gcAreas: res.gc.areas, gcQuant: res.gc.quant, irQuant: res.ir.quant });
      this.store.recordChecks(runId, q.checks);
      t.validate = now() - t0;

      const gq = res.gc.quant;
      const measured = { X_gc: gq.X, X_ir: res.ir.quant.X, etclRatio: gq.etclRatio, prod: gq.E * flows.Q * 60 };
      this.store.recordMeasurement(runId, { ...measured, conc: { AcOH: gq.A, EtOAc: gq.E, EtOH: gq.B, EtCl: gq.Cl } }, [irHash, peakHash, gcHash]);

      // 4. learn + decide (only from data that passed the gate)
      if (q.status === 'accepted' && this.learn) {
        t0 = now();
        this.twin.add(res);
        this.twin.calibrate();
        t.learn = now() - t0;
        t0 = now();
        if (!cond) this.nextPlan = this.propose();
        t.decide = now() - t0;
        this.bus.publish(TOPICS.measurement, runId, res.rigMinutes, measured);
      }
      t.data_to_decision = Object.values(t).reduce((a, b) => a + b, 0);
      this.store.recordTimings(runId, t);
      this.store.finishRun(runId, q.status, stream.steadyAt);

      attempts.push({
        n: ++this.attemptSeq, runId, decisionSeq: seq, attempt, fault, status: q.status, checks: q.checks, timings: t,
        cond: plan.cond, reason: plan.reason, optimizer: cond ? 'manual' : this._optimizer.id, flows, predBefore, predAfter: this.twin.predict(plan.cond),
        measured, inSpec: q.status === 'accepted' && meetsSpec(gq, this.spec), raw: { ...res, t_ss: stream.steadyAt ?? res.t_ss }, twinParams: this.twin.describe(),
      });
      if (q.status === 'accepted') break;
    }
    return attempts;
  }
}
