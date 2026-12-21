// Data quality: per-event validation while telemetry streams in, and run-level
// checks before a result is allowed to train the twin.
//   severity 'fail' -> run is quarantined (twin never learns from it), then retried
//   severity 'warn' -> run is accepted but flagged

import { GC_IS_EXPECTED_AREA } from '../twin/instruments.js';
import { feedConc } from '../twin/chemistry.js';

import CHANNEL_CONTRACT from '../../contracts/channels.json' with { type: 'json' };

// Channel ranges come from the shared contract (contracts/channels.json), the same
// file the Python lakehouse validates against.
export const CHANNEL_RANGES = Object.fromEntries(Object.entries(CHANNEL_CONTRACT.channels).map(([k, c]) => [k, [c.min, c.max]]));

// Limits are set from 500 clean baseline runs (npm run baseline): each sits more than
// 4 standard deviations beyond what normal noise and pump calibration bias produce.
export const THRESHOLDS = {
  flowDeviation: 0.05, // measured vs commanded flow (clean: 3.0% ± 0.4%)
  tempStd: 1.0, // degC
  isWindow: [0.75, 1.25], // internal standard area vs expected
  massBalance: 0.1, // (AcOH + EtOAc) recovered vs fed (clean: +1.3% ± 2.1%)
  irGcGap: 0.03, // conversion points (clean: 0.3 ± 0.3)
  spikeIr: 0.1,
  spikeP: 0.8,
  irResidual: 0.0035, // absorbance RMS left after the spectral fit (clean max 0.0018)
};

export function validateEvent(e) {
  const r = CHANNEL_RANGES[e.channel];
  if (!r) return `unknown channel ${e.channel}`;
  if (!Number.isFinite(e.value) || !Number.isFinite(e.t)) return `non-numeric value on ${e.channel}`;
  if (e.value < r[0] || e.value > r[1]) return `${e.channel}=${e.value.toFixed(3)} outside [${r[0]}, ${r[1]}]`;
  return null;
}

const median = (a) => {
  const s = [...a].sort((x, y) => x - y);
  return s.length % 2 ? s[(s.length - 1) / 2] : (s[s.length / 2 - 1] + s[s.length / 2]) / 2;
};

// Points that jump away from BOTH the readings before and after them (bubbles,
// electrical glitches). A genuine rise sits between the two, so it is not flagged.
export function findSpikes(series, limit) {
  const v = series.map((p) => p.value);
  const out = [];
  for (let i = 0; i < v.length; i++) {
    const before = v.slice(Math.max(0, i - 3), i);
    const after = v.slice(i + 1, i + 4);
    if (before.length < 2 || after.length < 2) continue;
    const mb = median(before), ma = median(after);
    if (v[i] - Math.max(mb, ma) > limit || Math.min(mb, ma) - v[i] > limit) out.push(i);
  }
  return out;
}

// Steady state on de-spiked IR: >= 2 residence times and last 6 readings within 1.5 points
export function detectSteadyState(ir, tau, spikes) {
  const clean = ir.filter((_, i) => !spikes.includes(i));
  for (let i = 5; i < clean.length; i++) {
    if (clean[i].t < 2 * tau) continue;
    const w = clean.slice(i - 5, i + 1).map((p) => p.value);
    if (Math.max(...w) - Math.min(...w) < 0.015) return clean[i].t;
  }
  return null;
}

const mean = (a) => a.reduce((s, v) => s + v, 0) / a.length;
const std = (a) => Math.sqrt(mean(a.map((v) => (v - mean(a)) ** 2)));
const pct = (v) => `${(v * 100).toFixed(1)}%`;

export function runChecks({ cond, flowsSet, stream, gcAreas, gcQuant, irQuant }) {
  const checks = [];
  const add = (id, severity, passed, detail) => checks.push({ id, severity, passed, detail });

  add('telemetry_valid', 'fail', stream.invalid.length === 0,
    stream.invalid.length ? `${stream.invalid.length} invalid readings, e.g. ${stream.invalid[0]}` : `${stream.count} readings, all in range`);

  add('steady_state_reached', 'fail', stream.steadyAt !== null,
    stream.steadyAt !== null ? `steady at ${stream.steadyAt.toFixed(1)} min` : 'IR never settled');

  const win = (ch) => stream.byChannel[ch].filter((p) => stream.steadyAt === null || p.t >= stream.steadyAt - 3 * (cond.tau / 10));
  const devs = ['A', 'B', 'C'].map((k) => {
    const meas = mean(win(`flow_${k}_mL_min`).map((p) => p.value));
    const set = flowsSet[`q${k}`];
    return { k, dev: (meas - set) / set };
  });
  const worst = devs.reduce((a, b) => (Math.abs(b.dev) > Math.abs(a.dev) ? b : a));
  add('flow_matches_command', 'fail', Math.abs(worst.dev) <= THRESHOLDS.flowDeviation,
    `worst pump ${worst.k}: ${worst.dev >= 0 ? '+' : ''}${pct(worst.dev)} vs commanded (limit ±${pct(THRESHOLDS.flowDeviation)})`);

  const tStd = std(stream.byChannel.T_block_C.map((p) => p.value));
  add('temperature_stable', 'warn', tStd <= THRESHOLDS.tempStd, `block temperature std ${tStd.toFixed(2)} °C`);

  const isRatio = gcAreas.IS / GC_IS_EXPECTED_AREA;
  add('gc_internal_standard', 'fail', isRatio >= THRESHOLDS.isWindow[0] && isRatio <= THRESHOLDS.isWindow[1],
    `internal standard area at ${pct(isRatio)} of expected`);

  const fed = feedConc(flowsSet).A;
  const recovered = gcQuant.A + gcQuant.E;
  const mb = recovered / fed - 1;
  add('mass_balance', 'fail', Math.abs(mb) <= THRESHOLDS.massBalance,
    `acetyl recovered ${recovered.toFixed(2)} M vs fed ${fed.toFixed(2)} M (${mb >= 0 ? '+' : ''}${pct(mb)})`);

  const ok = [gcQuant.X, irQuant.X].every((v) => Number.isFinite(v) && v >= -0.02 && v <= 1.02) && gcQuant.etclRatio >= 0;
  add('values_physical', 'fail', ok, `GC ${pct(gcQuant.X)}, IR ${pct(irQuant.X)}, EtCl/EtOAc ${pct(gcQuant.etclRatio)}`);

  const gap = Math.abs(irQuant.X - gcQuant.X);
  add('ir_gc_agreement', 'warn', gap <= THRESHOLDS.irGcGap,
    `IR and GC conversion differ by ${(gap * 100).toFixed(1)} points${gap > THRESHOLDS.irGcGap ? ': IR needs recalibration, GC kept as record' : ''}`);

  add('ir_fit_residual', 'warn', irQuant.residualRms <= THRESHOLDS.irResidual,
    `spectral fit residual ${irQuant.residualRms.toFixed(4)} AU${irQuant.residualRms > THRESHOLDS.irResidual ? ': unexplained absorbance, check probe for fouling or drift' : ''}`);

  add('telemetry_spikes', 'warn', stream.spikes.length === 0,
    stream.spikes.length ? `${stream.spikes.length} spike(s) removed before steady-state detection (likely gas bubble)` : 'no spikes');

  const status = checks.some((c) => c.severity === 'fail' && !c.passed) ? 'quarantined' : 'accepted';
  return { checks, status };
}
