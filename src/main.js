import { RigView } from './scene.js';
import { lineChart } from './charts.js';
import { SimulatedPlant } from './twin/plant.js';
import { Twin } from './twin/twin.js';
import { step } from './twin/campaign.js';
import { mulberry32 } from './twin/rng.js';
import { PRIOR, flowsFromConditions, flowsFeasible, PUMP_LIMITS } from './twin/chemistry.js';
import { IR_AXIS, pureBand, GC } from './twin/instruments.js';

const $ = (id) => document.getElementById(id);
const C1 = '#338ced', C2 = '#e76624', C3 = '#00a888';
const pct = (v, d = 1) => `${(v * 100).toFixed(d)}%`;

let plant, twin, rng, log, busy = false;
const view = new RigView($('rig'));

function reset() {
  plant = new SimulatedPlant(7);
  twin = new Twin();
  rng = mulberry32(11);
  log = [];
  view.setState({ running: false, X: 0, T: 25, flows: { qA: 0, qB: 0, qC: 0 } });
  $('status').textContent = 'Ready. The first twin-picked run uses the standard starting point (60 °C, 10 min, 2:1, 2 mol% HCl).';
  renderAll();
}

const spec = () => ({
  target: +$('target').value / 100,
  tol: +$('tol').value / 100,
  maxEtCl: +$('maxEtCl').value / 100,
});
const cond = () => ({ T: +$('T').value, tau: +$('tau').value, ratio: +$('ratio').value, cat: +$('cat').value });
const setCond = (c) => {
  for (const k of ['T', 'tau', 'ratio', 'cat']) $(k).value = c[k];
  onCond();
};

// live in-silico prediction for whatever is on the sliders
function onCond() {
  const c = cond();
  $('vT').textContent = `${c.T} °C`;
  $('vtau').textContent = `${c.tau} min`;
  $('vratio').textContent = `${c.ratio.toFixed(1)} : 1`;
  $('vcat').textContent = `${c.cat.toFixed(1)} mol%`;
  const f = flowsFromConditions(c);
  const ok = flowsFeasible(f);
  $('flows').innerHTML = `Pump setpoints &nbsp; A <b>${f.qA.toFixed(3)}</b> &nbsp; B <b>${f.qB.toFixed(3)}</b> &nbsp; C <b>${f.qC.toFixed(3)}</b> mL/min${ok ? '' : ` <span style="color:var(--warn)">&middot; outside pump range (${PUMP_LIMITS.min}–${PUMP_LIMITS.max} mL/min)</span>`}`;
  const p = twin.predict(c);
  const s = spec();
  const on = Math.abs(p.X - s.target) <= s.tol && p.etclRatio <= s.maxEtCl;
  $('pred').innerHTML = `Twin predicts (${twin.history.length ? `calibrated on ${twin.history.length} run${twin.history.length > 1 ? 's' : ''}` : 'literature prior, uncalibrated'}): conversion <b>${pct(p.X)}</b> &middot; EtCl/EtOAc <b>${pct(p.etclRatio, 2)}</b> &middot; EtOAc <b>${p.prod.toFixed(0)}</b> mmol/h ${on ? '<span class="badge ok">in spec</span>' : ''}`;
  $('runManual').disabled = busy || !ok;
}

function renderParams() {
  const d = twin.describe();
  const rows = [
    ['Main rate k<sub>f</sub> @60 °C (M⁻²min⁻¹)', PRIOR.kf_ref.toFixed(4), d.kf_ref.toFixed(4)],
    ['Activation energy E<sub>a</sub> (kJ/mol)', (PRIOR.Ea_f / 1000).toFixed(1), d.Ea_f_kJ.toFixed(1)],
    ['Side rate k<sub>2</sub> @60 °C (M⁻¹min⁻¹)', PRIOR.k2_ref.toExponential(2), d.k2_ref.toExponential(2)],
    ['Heater offset (°C)', '0.0', d.heaterOffset.toFixed(1)],
  ];
  $('params').innerHTML = `<tr><th>Parameter</th><th>Prior</th><th>Fitted</th></tr>` + rows.map((r) => `<tr><td>${r[0]}</td><td>${r[1]}</td><td>${r[2]}</td></tr>`).join('');
}

function bestIdx() {
  let b = -1;
  log.forEach((r, i) => {
    if (r.inSpec && (b < 0 || r.measured.prod > log[b].measured.prod)) b = i;
  });
  return b;
}

function renderTable() {
  const b = bestIdx();
  const head = ['Run', 'T °C', 'τ min', 'EtOH:AcOH', 'HCl mol%', 'Q<sub>A</sub>', 'Q<sub>B</sub>', 'Q<sub>C</sub>', 'Twin pred.', 'GC conv.', 'IR conv.', 'EtCl/EtOAc', 'EtOAc mmol/h', 'Spec', '<span class="why">Why this run</span>'];
  $('table').innerHTML = `<tr>${head.map((h, i) => `<th class="${i === 14 ? 'why' : ''}">${h}</th>`).join('')}</tr>` +
    log.map((r, i) => `<tr class="${i === b ? 'best' : ''}">
      <td>${r.n}</td><td>${r.cond.T}</td><td>${r.cond.tau}</td><td>${r.cond.ratio.toFixed(1)}</td><td>${r.cond.cat.toFixed(1)}</td>
      <td>${r.flows.qA.toFixed(3)}</td><td>${r.flows.qB.toFixed(3)}</td><td>${r.flows.qC.toFixed(3)}</td>
      <td>${pct(r.predBefore.X)}</td><td><b>${pct(r.measured.X_gc)}</b></td><td>${pct(r.measured.X_ir)}</td>
      <td>${pct(r.measured.etclRatio, 2)}</td><td>${r.measured.prod.toFixed(0)}</td>
      <td>${r.inSpec ? '<span class="badge ok">✓ in spec</span>' : '<span class="badge no">miss</span>'}</td>
      <td class="why">${r.reason}</td></tr>`).join('');
  const s = spec();
  const first = log.findIndex((r) => r.inSpec);
  if (!log.length) $('summary').innerHTML = '<span style="color:var(--text-secondary)">No runs yet.</span>';
  else if (first < 0) $('summary').innerHTML = `${log.length} run${log.length > 1 ? 's' : ''}, none in spec yet (target ${pct(s.target, 0)} ± ${pct(s.tol, 1)}).`;
  else {
    const r = log[b];
    $('summary').innerHTML = `<span class="ok">First in-spec run: #${first + 1}.</span> Best so far: run #${b + 1} — ${r.cond.T} °C, ${r.cond.tau} min, ${r.cond.ratio.toFixed(1)}:1, ${r.cond.cat.toFixed(1)} mol% HCl → <b>${pct(r.measured.X_gc)}</b> conversion, <b>${r.measured.prod.toFixed(0)}</b> mmol/h EtOAc (${(r.measured.prod / log[0].measured.prod).toFixed(1)}× run 1).`;
  }
}

function renderCharts() {
  const s = spec();
  lineChart($('cCampaign'), {
    series: [
      { name: 'Measured (GC)', color: C1, dots: true, points: log.map((r) => ({ x: r.n, y: r.measured.X_gc * 100 })) },
      { name: 'Twin prediction before run', color: C2, dots: true, hollow: true, line: false, points: log.map((r) => ({ x: r.n, y: r.predBefore.X * 100 })) },
    ],
    xLabel: 'Run', yLabel: 'Conversion (%)', xTicks: log.map((r) => r.n), fmtY: (v) => v.toFixed(1),
    xDomain: [0.6, Math.max(log.length, 2) + 0.4],
    yDomain: [Math.min(20, ...log.map((r) => r.measured.X_gc * 100 - 5)), Math.max(80, ...log.map((r) => r.measured.X_gc * 100 + 5))],
    band: { y0: (s.target - s.tol) * 100, y1: (s.target + s.tol) * 100, label: `target ${pct(s.target, 0)} ± ${pct(s.tol, 1)}` },
    empty: 'Run an experiment to start the campaign',
  });
  const last = log.at(-1);
  if (!last) {
    for (const id of ['cIR', 'cGC', 'cTrend']) lineChart($(id), { series: [], empty: 'Waiting for the first run' });
    return;
  }
  const q = last.raw.ir.quant, a = pureBand('AcOH'), e = pureBand('E');
  lineChart($('cIR'), {
    series: [
      { name: 'Measured', color: C1, points: IR_AXIS.map((x, i) => ({ x, y: last.raw.ir.spectrum[i] })) },
      { name: 'AcOH fit', color: C2, dash: '4 3', points: IR_AXIS.map((x, i) => ({ x, y: q.A * a[i] })) },
      { name: 'EtOAc fit', color: C3, dash: '4 3', points: IR_AXIS.map((x, i) => ({ x, y: q.E * e[i] })) },
    ],
    xLabel: 'Wavenumber (cm⁻¹)', yLabel: 'Absorbance', xReverse: true, fmtY: (v) => v.toFixed(2), fmtX: (v) => v.toFixed(0),
  });
  const gcPts = GC.axis.map((t, i) => ({ x: t, y: last.raw.gc.trace[i] }));
  const ann = Object.values(GC.peaks).map((p) => {
    const i = Math.round(p.rt / 0.01);
    return { x: p.rt, y: Math.max(...last.raw.gc.trace.slice(Math.max(0, i - 4), i + 5)), text: p.label.replace(' (IS)', ' IS') };
  });
  lineChart($('cGC'), { series: [{ name: 'FID', color: C1, points: gcPts }], xLabel: 'Retention time (min)', yLabel: 'FID signal (a.u.)', annotations: ann, fmtY: (v) => v.toFixed(0), fmtX: (v) => v.toFixed(2) });
  lineChart($('cTrend'), {
    series: [{ name: 'IR conversion', color: C1, points: last.raw.ir.trace.map((p) => ({ x: p.t, y: p.X * 100 })) }],
    yDomain: (() => { const ys = last.raw.ir.trace.map((p) => p.X * 100); return [Math.min(...ys) - 3, Math.max(...ys) + 3]; })(),
    xLabel: 'Time after setpoint change (min)', yLabel: 'Conversion from IR (%)', fmtY: (v) => v.toFixed(1), fmtX: (v) => v.toFixed(1),
    vline: { x: last.raw.t_ss, label: 'steady → GC sample' },
  });
}

function renderAll() {
  renderParams();
  renderTable();
  renderCharts();
  onCond();
  $('rigClock').textContent = `Rig time ${Math.round(plant.clock)} min`;
}

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
function setBusy(b) {
  busy = b;
  for (const id of ['runManual', 'runNext', 'runAll', 'reset']) $(id).disabled = b;
}

async function doStep(manual) {
  const s = spec();
  const c = manual ? cond() : null;
  // show the run on the rig before computing
  const planned = c || (log.length ? null : { T: 60, tau: 10, ratio: 2, cat: 2 });
  if (planned) view.setState({ flows: flowsFromConditions(planned), T: planned.T, running: true });
  $('status').textContent = `Run ${log.length + 1}: ${manual ? 'running your conditions' : 'twin choosing conditions'} → pumps → coil → IR → GC…`;
  await sleep(60);
  const r = await step({ plant, twin, spec: s, rng, cond: c });
  view.setState({ flows: r.flows, T: r.cond.T, running: true });
  await sleep(700);
  view.setState({ X: r.measured.X_ir, gcX: r.measured.X_gc, etcl: r.measured.etclRatio });
  log.push(r);
  if (!manual) setCond(r.cond);
  $('status').innerHTML = `Run ${r.n}: GC conversion <b>${pct(r.measured.X_gc)}</b> (twin had predicted ${pct(r.predBefore.X)}). ${r.inSpec ? '<span style="color:#6fd682">In spec.</span>' : 'Not in spec.'} Twin re-fit on ${r.n} run${r.n > 1 ? 's' : ''}.`;
  renderAll();
}

$('runManual').onclick = async () => { setBusy(true); await doStep(true); setBusy(false); onCond(); };
$('runNext').onclick = async () => { setBusy(true); await doStep(false); setBusy(false); onCond(); };
$('runAll').onclick = async () => {
  setBusy(true);
  const budget = +$('budget').value;
  while (log.length < budget) await doStep(false);
  view.setState({ running: false });
  setBusy(false);
  onCond();
};
$('reset').onclick = reset;
for (const id of ['T', 'tau', 'ratio', 'cat', 'target', 'tol', 'maxEtCl']) $(id).addEventListener('input', onCond);
for (const id of ['target', 'tol']) $(id).addEventListener('change', renderCharts);

function download(name, text, type) {
  const a = document.createElement('a');
  a.href = URL.createObjectURL(new Blob([text], { type }));
  a.download = name;
  a.click();
}
function campaignCSV() {
  const head = 'run,T_C,tau_min,ratio,cat_mol_pct,qA,qB,qC,twin_pred_X,gc_X,ir_X,etcl_ratio,etoac_mmol_h,in_spec';
  const rows = log.map((r) => [r.n, r.cond.T, r.cond.tau, r.cond.ratio, r.cond.cat, r.flows.qA, r.flows.qB, r.flows.qC, r.predBefore.X, r.measured.X_gc, r.measured.X_ir, r.measured.etclRatio, r.measured.prod, r.inSpec].map((v) => (typeof v === 'number' ? +v.toFixed(5) : v)).join(','));
  return [head, ...rows].join('\n');
}
$('csv').onclick = () => download('campaign.csv', campaignCSV(), 'text/csv');
$('copy').onclick = async () => {
  try {
    await navigator.clipboard.writeText(campaignCSV());
    $('copy').textContent = 'Copied';
  } catch {
    $('copy').textContent = 'Copy blocked';
  }
  setTimeout(() => ($('copy').textContent = 'Copy CSV'), 1500);
};
$('json').onclick = () => download('campaign.json', JSON.stringify({ spec: spec(), twin: twin.describe(), runs: log.map(({ raw, ...r }) => r) }, null, 2), 'application/json');

let rt;
new ResizeObserver(() => { clearTimeout(rt); rt = setTimeout(renderCharts, 120); }).observe(document.querySelector('.charts'));
reset();
