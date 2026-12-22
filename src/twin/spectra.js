// Inline FTIR as a high-frequency stream: one full spectrum (126 points, 1600-1850 cm-1)
// several times per telemetry tick, plus the asynchronous GC result with its own clock.
// Uses its own random stream, so adding the stream changes none of the run's numbers.
import { irAcquire, IR_AXIS } from './instruments.js';
import { feedConc } from './chemistry.js';
import { mulberry32 } from './rng.js';

export const FRAMES_PER_TICK = 4;
export const GC_RUNTIME_MIN = 10; // injection to finished chromatogram

export function seedFrom(text) {
  let h = 2166136261;
  for (let i = 0; i < text.length; i++) h = Math.imul(h ^ text.charCodeAt(i), 16777619) >>> 0;
  return h;
}

const BUBBLE_OFFSET = 0.35; // what the plant adds to the IR conversion reading during a bubble

export function spectralFrames(res, { runId, fault = null }) {
  const rng = mulberry32(seedFrom(`${runId}/ftir`));
  const c0 = feedConc(res.flowsSet);
  const trace = res.ir.trace;
  const bubbleAt = fault === 'bubble' ? Math.floor(trace.length * 0.8) : -1;
  const isBubble = (i) => bubbleAt >= 0 && (i === bubbleAt || i === bubbleAt + 1);
  const X = trace.map((p, i) => p.X - (isBubble(i) ? BUBBLE_OFFSET : 0));
  const frames = [];
  for (let i = 0; i < trace.length - 1; i++) {
    for (let k = 0; k < FRAMES_PER_TICK; k++) {
      const f = k / FRAMES_PER_TICK;
      const t = trace[i].t + f * (trace[i + 1].t - trace[i].t);
      const x = X[i] + f * (X[i + 1] - X[i]);
      let a = irAcquire({ A: c0.A * (1 - x), E: c0.A * x, W: c0.A * x }, rng);
      if (fault === 'irDrift') a = a.map((y, j) => y + 0.09 * Math.exp(-0.5 * ((IR_AXIS[j] - 1748) / 22) ** 2));
      if (isBubble(i)) a = a.map((y) => 0.25 * y); // gas in the cell: most of the path length is lost
      frames.push({ seq: frames.length, t_min: t, absorbance: a.map((y) => Math.round(y * 1e5) / 1e5) });
    }
  }
  return frames;
}

/** GC result as the instrument reports it: its own clock, which runs a little off the rig's. */
export function chromatogram(res, { runId, startIso }) {
  const rng = mulberry32(seedFrom(`${runId}/gc-clock`));
  const skewS = (rng() - 0.5) * 3; // +/- 1.5 s, as between two unsynchronized PCs
  const injectAbs = Date.parse(startIso) + res.t_ss * 60000;
  return {
    injected_at_min: res.t_ss, // rig time when the rig fired the sample valve (the trigger it sent)
    completed_at_min: res.t_ss + GC_RUNTIME_MIN,
    gc_clock_injected_at: new Date(injectAbs + skewS * 1000).toISOString(),
    areas: res.gc.areas, quant: res.gc.quant, trace: res.gc.trace,
  };
}
