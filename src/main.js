import initSqlJs from 'sql.js';
import wasmUrl from 'sql.js/dist/sql-wasm.wasm?url';
import { RigView } from './scene.js';
import { lineChart } from './charts.js';
import { SimulatedPlant, FAULTS } from './twin/plant.js';
import { Twin } from './twin/twin.js';
import { mulberry32 } from './twin/rng.js';
import { PRIOR, flowsFromConditions, flowsFeasible, PUMP_LIMITS } from './twin/chemistry.js';
import { IR_AXIS, pureBand, GC } from './twin/instruments.js';
import { ProvenanceStore } from './data/store.js';
import { LabPipeline } from './pipeline/pipeline.js';
import { campaignToOrdStyle } from './data/exports.js';
import { OPTIMIZERS } from './optimizers/index.js';

const $ = (id) => document.getElementById(id);
const C1 = '#338ced', C2 = '#e76624', C3 = '#00a888';
const pct = (v, d = 1) => `${(v * 100).toFixed(d)}%`;
const esc = (s) => String(s).replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' })[c]);
const short = (h) => `${h.slice(0, 10)}…`;
const FAULT_LABEL = { pumpStall: 'pump C stall', irDrift: 'IR drift', bubble: 'gas bubble', gcNoIS: 'no internal std' };

let SQL, plant, twin, store, pipeline, log = [], busy = false, selected = null;
const view = new RigView($('rig'));
const SEED = 7;

const spec = () => ({ target: +$('target').value / 100, tol: +$('tol').value / 100, maxEtCl: +$('maxEtCl').value / 100 });
const accepted = () => log.filter((r) => r.status === 'accepted');

async function reset() {
  SQL ??= await initSqlJs({ locateFile: () => wasmUrl });
  plant = new SimulatedPlant(SEED);
  twin = new Twin();
  store = new ProvenanceStore(SQL);
  pipeline = await new LabPipeline({ plant, twin, store, rng: mulberry32(11), spec: spec(), seed: SEED, optimizer: OPTIMIZERS[$('optimizer').value] }).init();
  log = [];
  selected = null;
  view.setState({ running: false, X: 0, T: 25, flows: { qA: 0, qB: 0, qC: 0 } });
  $('status').textContent = 'Ready. The first twin-picked run uses the standard starting point (60 °C, 10 min, 2:1, 2 mol% HCl).';
  renderAll();
}

const cond = () => ({ T: +$('T').value, tau: +$('tau').value, ratio: +$('ratio').value, cat: +$('cat').value });
const setCond = (c) => {
  for (const k of ['T', 'tau', 'ratio', 'cat']) $(k).value = c[k];
  onCond();
};

// live in-silico prediction for whatever is on the sliders
function onCond() {
  if (!twin) return;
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
  const n = twin.history.length;
  $('pred').innerHTML = `Twin predicts (${n ? `calibrated on ${n} accepted run${n > 1 ? 's' : ''}` : 'literature prior, uncalibrated'}): conversion <b>${pct(p.X)}</b> &middot; EtCl/EtOAc <b>${pct(p.etclRatio, 2)}</b> &middot; EtOAc <b>${p.prod.toFixed(0)}</b> mmol/h ${on ? '<span class="badge ok">in spec</span>' : ''}`;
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

function best() {
  return accepted().filter((r) => r.inSpec).reduce((b, r) => (!b || r.measured.prod > b.measured.prod ? r : b), null);
}

function statusBadge(r) {
  if (r.status === 'quarantined') return '<span class="badge quar">✗ quarantined</span>';
  const warns = r.checks.filter((c) => !c.passed).length;
  return warns ? `<span class="badge warn">⚠ accepted, ${warns} warning${warns > 1 ? 's' : ''}</span>` : '<span class="badge ok">✓ accepted</span>';
}

function renderTable() {
  const b = best();
  const head = ['Run', 'Data status', 'T °C', 'τ min', 'EtOH:AcOH', 'HCl mol%', 'Q<sub>A</sub>', 'Q<sub>B</sub>', 'Q<sub>C</sub>', 'Twin pred.', 'GC conv.', 'IR conv.', 'EtCl/EtOAc', 'EtOAc mmol/h', 'Spec', '<span class="why">Why this run</span>'];
  $('table').innerHTML = `<tr>${head.map((h, i) => `<th class="${i === 15 ? 'why' : ''}">${h}</th>`).join('')}</tr>` +
    log.map((r) => `<tr data-run="${r.runId}" class="${r === b ? 'best' : ''} ${r.status === 'quarantined' ? 'quar' : ''} ${selected === r.runId ? 'sel' : ''}">
      <td>${r.decisionSeq}${r.attempt > 1 ? `<span class="fault">retry</span>` : ''}</td>
      <td>${statusBadge(r)}${r.fault ? `<span class="fault">injected: ${FAULT_LABEL[r.fault]}</span>` : ''}</td>
      <td>${r.cond.T}</td><td>${r.cond.tau}</td><td>${r.cond.ratio.toFixed(1)}</td><td>${r.cond.cat.toFixed(1)}</td>
      <td>${r.flows.qA.toFixed(3)}</td><td>${r.flows.qB.toFixed(3)}</td><td>${r.flows.qC.toFixed(3)}</td>
      <td>${pct(r.predBefore.X)}</td><td><b>${pct(r.measured.X_gc)}</b></td><td>${pct(r.measured.X_ir)}</td>
      <td>${pct(r.measured.etclRatio, 2)}</td><td>${r.measured.prod.toFixed(0)}</td>
      <td>${r.status === 'quarantined' ? '<span class="badge no">not used</span>' : r.inSpec ? '<span class="badge ok">✓ in spec</span>' : '<span class="badge no">miss</span>'}</td>
      <td class="why">${esc(r.reason)}</td></tr>`).join('');
  const s = spec();
  const acc = accepted();
  const first = acc.find((r) => r.inSpec);
  const q = log.length - acc.length;
  const qNote = q ? ` ${q} attempt${q > 1 ? 's' : ''} quarantined by the quality gate and retried.` : '';
  if (!log.length) $('summary').innerHTML = '<span style="color:var(--text-secondary)">No runs yet.</span>';
  else if (!first) $('summary').innerHTML = `${acc.length} accepted run${acc.length !== 1 ? 's' : ''}, none in spec yet (target ${pct(s.target, 0)} ± ${pct(s.tol, 1)}).${qNote}`;
  else {
    $('summary').innerHTML = `<span class="ok">First in-spec run: #${first.decisionSeq}.</span> Best so far: run #${b.decisionSeq}: ${b.cond.T} °C, ${b.cond.tau} min, ${b.cond.ratio.toFixed(1)}:1, ${b.cond.cat.toFixed(1)} mol% HCl → <b>${pct(b.measured.X_gc)}</b> conversion, <b>${b.measured.prod.toFixed(0)}</b> mmol/h EtOAc (${(b.measured.prod / acc[0].measured.prod).toFixed(1)}× run 1).${qNote}`;
  }
}

function renderCharts() {
  const s = spec();
  const acc = accepted();
  const n = pipeline ? pipeline.decisionSeq : 0;
  lineChart($('cCampaign'), {
    series: [
      { name: 'Measured (GC)', color: C1, dots: true, points: acc.map((r) => ({ x: r.decisionSeq, y: r.measured.X_gc * 100 })) },
      { name: 'Twin prediction before run', color: C2, dots: true, hollow: true, line: false, points: acc.map((r) => ({ x: r.decisionSeq, y: r.predBefore.X * 100 })) },
    ],
    xLabel: 'Run', yLabel: 'Conversion (%)', xTicks: acc.map((r) => r.decisionSeq), fmtY: (v) => v.toFixed(1),
    xDomain: [0.6, Math.max(n, 2) + 0.4],
    yDomain: [Math.min(20, ...acc.map((r) => r.measured.X_gc * 100 - 5)), Math.max(80, ...acc.map((r) => r.measured.X_gc * 100 + 5))],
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

const median = (a) => {
  const s = [...a].sort((x, y) => x - y);
  return s.length ? (s.length % 2 ? s[(s.length - 1) / 2] : (s[s.length / 2 - 1] + s[s.length / 2]) / 2) : 0;
};

function renderPipeline() {
  const st = store.stats();
  $('pipeSummary').innerHTML = log.length
    ? `${st.runs} runs recorded &middot; <b>${st.accepted}</b> accepted, <b>${st.quarantined}</b> quarantined &middot; ${st.telemetry.toLocaleString()} telemetry readings &middot; ${st.artifacts} raw files (SHA-256) &middot; ${st.checks} quality checks`
    : '<span style="color:var(--text-secondary)">Every run is recorded here with its full lineage once the campaign starts.</span>';
  const runId = selected ?? log.at(-1)?.runId;
  const L = runId ? store.lineage(runId) : null;
  if (!L) {
    $('lineage').innerHTML = '<li><span class="k">No run selected yet.</span></li>';
    $('checks').innerHTML = '';
  } else {
    const cal = L.calibration;
    const c = JSON.parse(L.conditions_json);
    const art = L.artifacts.map((a) => `${esc(a.kind)} <span class="k">(${esc(a.format)}, ${(a.bytes / 1024).toFixed(1)} kB)</span> <code>${short(a.hash)}</code>`).join('<br>');
    $('lineage').innerHTML = [
      `<b>Decision #${L.decision_seq}</b> <span class="k">by ${esc(L.optimizer)}</span><br>${esc(L.reason)}. Predicted conversion ${pct(L.predicted_conv)}.`,
      `<b>Command</b> <span class="k">to the rig</span><br>${c.T} °C &middot; pumps A ${L.q_a_ml_min.toFixed(3)}, B ${L.q_b_ml_min.toFixed(3)}, C ${L.q_c_ml_min.toFixed(3)} mL/min`,
      `<b>Calibration state</b> <code>${short(L.calibration_id)}</code><br><span class="k">${esc(cal.ftir.method)}; GC ${esc(cal.gc.method)} (${esc(cal.gc.internal_standard)}); ${esc(cal.pumps.model)}</span>`,
      `<b>Telemetry</b><br>${L.telemetry_points} readings streamed${L.injected_fault ? ` <span class="fault">injected fault: ${esc(FAULTS[L.injected_fault])}</span>` : ''}`,
      `<b>Raw files</b> <span class="k">content-addressed</span><br>${art}`,
      `<b>Measurement</b><br>GC ${pct(L.conv_gc)}, IR ${pct(L.conv_ir)}, EtCl/EtOAc ${pct(L.etcl_ratio, 2)} <span class="k">derived from ${JSON.parse(L.derived_from_json).length} files</span>`,
      `<b>Status: ${L.status === 'accepted' ? '✓ accepted, twin trained on it' : '✗ quarantined, twin never saw it'}</b> <span class="k">attempt ${L.attempt}, run id ${esc(L.run_id)}</span>`,
    ].map((x) => `<li>${x}</li>`).join('');
    $('checks').innerHTML = L.checks.map((k) => {
      const cls = k.passed ? 'pass' : k.severity === 'fail' ? 'fail' : 'warn';
      const ico = k.passed ? '✓' : k.severity === 'fail' ? '✗' : '⚠';
      return `<tr><td><span class="ico ${cls}">${ico}</span>${esc(k.check_id.replaceAll('_', ' '))}</td><td>${esc(k.detail)}</td></tr>`;
    }).join('');
  }
  const rows = store.all('SELECT stage, ms FROM pipeline_timings');
  const labels = { stream: 'Stream processing', persist: 'Store raw files + telemetry', validate: 'Quality checks', learn: 'Twin recalibration', decide: 'Plan next run', data_to_decision: 'Data → next decision' };
  $('latency').innerHTML = rows.length
    ? Object.entries(labels).map(([k, lab]) => {
        const v = rows.filter((r) => r.stage === k).map((r) => r.ms);
        return v.length ? `<tr><td>${lab}</td><td class="num">${median(v).toFixed(1)} ms</td></tr>` : '';
      }).join('')
    : '';
  $('dlJdx').disabled = !L;
  $('dlOrd').disabled = !log.length;
}

function renderAll() {
  renderParams();
  renderTable();
  renderCharts();
  renderPipeline();
  onCond();
  $('rigClock').textContent = `Rig time ${Math.round(plant.clock)} min`;
}

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
function setBusy(b) {
  busy = b;
  for (const id of ['runManual', 'runNext', 'runAll', 'reset']) $(id).disabled = b;
}

async function doStep(manual) {
  pipeline.spec = spec();
  pipeline.optimizer = OPTIMIZERS[$('optimizer').value];
  const c = manual ? cond() : null;
  const fault = $('fault').value;
  const planned = c || (log.length ? null : { T: 60, tau: 10, ratio: 2, cat: 2 });
  if (planned) view.setState({ flows: flowsFromConditions(planned), T: planned.T, running: true });
  $('status').textContent = `Run ${pipeline.decisionSeq + 1}: ${manual ? 'running your conditions' : `${pipeline.optimizer.label} choosing conditions`} → pumps → coil → IR → GC → quality gate…`;
  await sleep(60);
  const attempts = await pipeline.step({ cond: c, faults: fault ? { [fault]: true } : {} });
  $('fault').value = '';
  const r = attempts.at(-1);
  view.setState({ flows: r.flows, T: r.cond.T, running: true });
  await sleep(600);
  view.setState({ X: r.measured.X_ir, gcX: r.measured.X_gc, etcl: r.measured.etclRatio });
  log.push(...attempts);
  selected = attempts[0].runId;
  if (!manual) setCond(r.cond);
  const q = attempts.find((a) => a.status === 'quarantined');
  const qMsg = q ? `<span style="color:#f08a8a">Attempt 1 quarantined</span> (${esc(q.checks.filter((k) => !k.passed && k.severity === 'fail').map((k) => k.id.replaceAll('_', ' ')).join(', '))}), retried. ` : '';
  $('status').innerHTML = r.status === 'accepted'
    ? `${qMsg}Run ${r.decisionSeq}: GC conversion <b>${pct(r.measured.X_gc)}</b> (twin had predicted ${pct(r.predBefore.X)}). ${r.inSpec ? '<span style="color:#6fd682">In spec.</span>' : 'Not in spec.'} Twin re-fit on ${twin.history.length} accepted run${twin.history.length > 1 ? 's' : ''}.`
    : `${qMsg}Retry also failed quality checks; nothing was learned from this run.`;
  renderAll();
}

$('runManual').onclick = async () => { setBusy(true); await doStep(true); setBusy(false); onCond(); };
$('runNext').onclick = async () => { setBusy(true); await doStep(false); setBusy(false); onCond(); };
$('runAll').onclick = async () => {
  setBusy(true);
  const budget = +$('budget').value;
  while (pipeline.decisionSeq < budget) await doStep(false);
  view.setState({ running: false });
  setBusy(false);
  onCond();
};
$('reset').onclick = () => reset();
for (const id of ['T', 'tau', 'ratio', 'cat', 'target', 'tol', 'maxEtCl']) $(id).addEventListener('input', onCond);
for (const id of ['target', 'tol']) $(id).addEventListener('change', renderCharts);
$('table').addEventListener('click', (e) => {
  const tr = e.target.closest('tr[data-run]');
  if (!tr) return;
  selected = tr.dataset.run;
  renderTable();
  renderPipeline();
  document.querySelector('.pipeline').scrollIntoView({ behavior: 'smooth', block: 'nearest' });
});

function download(name, data, type) {
  const a = document.createElement('a');
  a.href = URL.createObjectURL(new Blob([data], { type }));
  a.download = name;
  a.click();
}
function campaignCSV() {
  const head = 'run,attempt,data_status,injected_fault,T_C,tau_min,ratio,cat_mol_pct,qA,qB,qC,twin_pred_X,gc_X,ir_X,etcl_ratio,etoac_mmol_h,in_spec,run_id';
  const rows = log.map((r) => [r.decisionSeq, r.attempt, r.status, r.fault ?? '', r.cond.T, r.cond.tau, r.cond.ratio, r.cond.cat, r.flows.qA, r.flows.qB, r.flows.qC, r.predBefore.X, r.measured.X_gc, r.measured.X_ir, r.measured.etclRatio, r.measured.prod, r.inSpec, r.runId].map((v) => (typeof v === 'number' ? +v.toFixed(5) : v)).join(','));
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
$('dlDb').onclick = () => download('labtwin.sqlite', store.export(), 'application/vnd.sqlite3');
$('dlJdx').onclick = () => {
  const runId = selected ?? log.at(-1)?.runId;
  const h = store.one("SELECT hash FROM run_artifacts WHERE run_id = ? AND kind = 'ir_spectrum'", [runId])?.hash;
  if (h) download(`${runId}.jdx`, store.artifactText(h), 'chemical/x-jcamp-dx');
};
$('dlOrd').onclick = () => {
  const rows = store.all('SELECT * FROM lineage ORDER BY decision_seq, attempt');
  const campaign = store.one('SELECT * FROM campaigns');
  download('campaign.ord-style.json', JSON.stringify(campaignToOrdStyle({ campaign, rows }), null, 2), 'application/json');
};

let rt;
new ResizeObserver(() => { clearTimeout(rt); rt = setTimeout(renderCharts, 120); }).observe(document.querySelector('.charts'));
reset();
