// Quality-gate service: assembles each run from its telemetry stream and raw
// instrument data, stores the raw files content-addressed, runs the 10 checks and
// publishes the verdict.
//   in: rig.telemetry, rig.spectrum, rig.chromatogram, rig.raw   out: rig.steady, rig.instrument, lab.quality, lab.measurement, lab.run, lab.state
import { mkdirSync, writeFileSync, renameSync, existsSync } from 'node:fs';
import { join } from 'node:path';
import { startService, config } from './runtime.mjs';
import { RunStream, CALIBRATION } from '../src/pipeline/pipeline.js';
import { runChecks } from '../src/pipeline/quality.js';
import { irToJcamp, gcTraceToCsv, gcPeakTable } from '../src/data/exports.js';
import { sha256, stableJson } from '../src/data/hash.js';
import { flowsFromConditions } from '../src/twin/chemistry.js';
import { transition } from '../src/orchestration/state.js';
import { ingestChecks } from '../src/pipeline/ingest.js';

const { artifactDir } = config();
mkdirSync(artifactDir, { recursive: true });
const calibrationId = await sha256(stableJson(CALIBRATION));

async function putArtifact(content) {
  const hash = await sha256(content);
  const path = join(artifactDir, hash);
  if (!existsSync(path)) {
    writeFileSync(path + '.tmp', content);
    renameSync(path + '.tmp', path); // same name for the same bytes: rewrites are harmless
  }
  return hash;
}

async function finish(run, bus) {
  const raw = run.raw;
  const gc = run.chrom;
  const runId = raw.run_id;
  const cond = raw.conditions;
  const at = (m) => new Date(raw.epoch_ms + m * 60000).toISOString();
  const proc = new RunStream(cond.tau);
  for (const e of run.tel.sort((a, b) => a.seq - b.seq)) proc.ingest({ payload: e });
  const stream = proc.finish();
  bus.publish('rig.steady', runId, at(raw.start_clock + (stream.steadyAt ?? 0)), { steady_at_min: stream.steadyAt, spikes_removed: stream.spikes.length });

  const irHash = await putArtifact(irToJcamp(raw.ir.spectrum, { runId, cond }));
  const gcHash = await putArtifact(gcTraceToCsv(gc.trace));
  const peakHash = await putArtifact(gcPeakTable(gc.areas));
  bus.publish('rig.instrument', runId, at(raw.rig_minutes), { ir_sha256: irHash, gc_sha256: gcHash, peaks_sha256: peakHash });

  const flows = flowsFromConditions(cond);
  const q = runChecks({ cond, flowsSet: flows, stream, gcAreas: gc.areas, gcQuant: gc.quant, irQuant: raw.ir.quant });
  // ingestion checks on the asynchronous streams (warn-level: they never change the verdict)
  q.checks.push(...ingestChecks({ frames: run.frames, expectedFrames: raw.spectrum_count, chrom: gc, startIso: at(raw.start_clock),
    steadyAt: stream.steadyAt, gcConversion: gc.quant.X }));
  bus.publish('lab.quality', runId, at(raw.rig_minutes), { status: q.status, checks: q.checks });
  const gq = gc.quant;
  bus.publish('lab.measurement', runId, at(raw.rig_minutes), {
    conv_gc: gq.X, conv_ir: raw.ir.quant.X, etcl_ratio: gq.etclRatio, etoac_mmol_h: gq.E * flows.Q * 60,
    used_for_learning: q.status === 'accepted', derived_from: [irHash, peakHash, gcHash],
  });
  transition(bus, { entity: 'run', id: runId, from: 'measured', to: q.status, campaignId: raw.campaign_id, tenant: raw.tenant ?? null,
    eventTime: at(raw.rig_minutes), reason: q.checks.filter((c) => !c.passed).map((c) => c.id).join(',') || null });
  bus.publish('lab.run', runId, at(raw.rig_minutes), {
    run_id: runId, campaign_id: raw.campaign_id, decision_id: raw.decision_id, attempt: raw.attempt, status: q.status,
    injected_fault: raw.fault, steady_at_min: stream.steadyAt, calibration_id: calibrationId,
  });
}

await startService({
  name: 'gate',
  inputs: ['rig.telemetry', 'rig.spectrum', 'rig.chromatogram', 'rig.raw'],
  init: () => ({ runs: new Map() }),
  async handle(topic, env, { replay, state, bus }) {
    // four streams per run, in any order and interleaved with other runs
    const run = state.runs.get(env.key) ?? { tel: [], frames: [], chrom: null, raw: null, live: false };
    state.runs.set(env.key, run);
    run.live ||= !replay;
    if (topic === 'rig.telemetry') run.tel.push(env.payload);
    else if (topic === 'rig.spectrum') run.frames.push(env.payload);
    else if (topic === 'rig.chromatogram') run.chrom = env.payload;
    else run.raw = env.payload;
    const r = run.raw;
    if (!r || !run.chrom || run.tel.length < r.telemetry_count || run.frames.length < r.spectrum_count) return false; // still assembling
    state.runs.delete(env.key);
    await finish(run, bus);
    return run.live;
  },
});
