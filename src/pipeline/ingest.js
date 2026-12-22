// Ingestion checks for the asynchronous instrument streams: is the spectral stream
// complete and sane, is the GC sample aligned with the spectra and with steady state,
// do the instrument clocks agree. All warn-level: they flag hardware and sensor faults
// for a person to look at; the fail-level quality gate decides what the twin learns from.
import { IR_AXIS, irQuant } from '../twin/instruments.js';
import { FRAMES_PER_TICK } from '../twin/spectra.js';

export const INGEST_LIMITS = {
  saturationAU: 1.5, // absorbance above which the detector is no longer linear
  bubbleFraction: 0.5, // frame total absorbance below this share of the run median
  clockSkewS: 5, // GC clock vs rig clock at injection
  alignToleranceFrames: 1, // nearest spectrum must be within this many frame intervals of the injection
  steadyToleranceTicks: 2, // the rig's sampling trigger may lead the gate's own steady-state detection by this much
  irGcGap: 0.03,
};

const median = (a) => {
  const s = [...a].sort((x, y) => x - y);
  return s.length ? s[Math.floor(s.length / 2)] : 0;
};

export function ingestChecks({ frames, expectedFrames, chrom, startIso, steadyAt, gcConversion }) {
  const checks = [];
  const add = (id, passed, detail, extra = {}) => checks.push({ id, severity: 'warn', passed, detail, ...extra });
  const L = INGEST_LIMITS;

  const sorted = [...frames].sort((a, b) => a.seq - b.seq);
  const gaps = sorted.filter((f, i) => f.seq !== i).length;
  const badShape = sorted.filter((f) => f.absorbance.length !== IR_AXIS.length || f.absorbance.some((y) => !Number.isFinite(y))).length;
  const saturated = sorted.filter((f) => Math.max(...f.absorbance) > L.saturationAU).length;
  add('spectra_complete', sorted.length === expectedFrames && gaps === 0 && badShape === 0 && saturated === 0,
    `${sorted.length}/${expectedFrames} spectra, ${gaps} sequence gaps, ${badShape} malformed, ${saturated} saturated (> ${L.saturationAU} AU)`);

  // a bubble cuts the optical path for a few spectra: compare each spectrum's peak
  // absorbance with the median of its neighbours (+/- 12 spectra), so slow chemistry
  // changes (the reactor filling, conversion rising) don't count
  const peaks = sorted.map((f) => Math.max(...f.absorbance));
  const dropped = peaks.filter((v, i) => v < L.bubbleFraction * median(peaks.slice(Math.max(0, i - 12), i + 13))).length;
  add('ir_cell_signal', dropped === 0, dropped ? `${dropped} spectra lost most of their absorbance: gas bubble in the IR cell` : 'no signal dropouts');

  // align the GC injection (rig trigger time) with the spectral stream
  const inj = chrom.injected_at_min;
  const dt = sorted.length > 1 ? sorted[1].t_min - sorted[0].t_min : 0;
  let nearest = null;
  for (const f of sorted) if (!nearest || Math.abs(f.t_min - inj) < Math.abs(nearest.t_min - inj)) nearest = f;
  const offset = nearest ? Math.abs(nearest.t_min - inj) : Infinity;
  const skewS = (Date.parse(chrom.gc_clock_injected_at) - (Date.parse(startIso) + inj * 60000)) / 1000;
  const early = steadyAt != null && inj + L.steadyToleranceTicks * FRAMES_PER_TICK * dt < steadyAt;
  const timingOk = offset <= L.alignToleranceFrames * dt + 1e-9 && chrom.completed_at_min > inj && !early;
  add('gc_timing', timingOk && Math.abs(skewS) <= L.clockSkewS,
    `GC injected at ${inj.toFixed(2)} min, nearest spectrum ${(offset * 60).toFixed(0)} s away; GC clock ${skewS >= 0 ? '+' : ''}${skewS.toFixed(1)} s vs rig` +
    `${Math.abs(skewS) > L.clockSkewS ? ': clocks out of sync, aligned on the rig trigger' : ''}` +
    `${early ? ': sampled before steady state' : ''}`,
    { alignment: { injected_at_min: inj, nearest_frame_seq: nearest?.seq ?? null, offset_s: offset * 60, gc_clock_skew_s: skewS } });

  const xIr = nearest ? irQuant(nearest.absorbance).X : NaN;
  const gap = Math.abs(xIr - gcConversion);
  add('ir_gc_aligned', gap <= L.irGcGap,
    `IR at the GC injection reads ${(xIr * 100).toFixed(1)}%, GC ${(gcConversion * 100).toFixed(1)}% (gap ${(gap * 100).toFixed(1)} points)`,
    { ir_at_injection: xIr });
  return checks;
}
