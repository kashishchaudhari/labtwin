// Small dependency-free SVG line/dot charts with a hover crosshair + tooltip.
const NS = 'http://www.w3.org/2000/svg';
const el = (tag, attrs = {}, parent) => {
  const e = document.createElementNS(NS, tag);
  for (const [k, v] of Object.entries(attrs)) e.setAttribute(k, v);
  if (parent) parent.appendChild(e);
  return e;
};

function niceTicks(min, max, n = 5) {
  const span = max - min || 1;
  const step0 = span / n;
  const mag = 10 ** Math.floor(Math.log10(step0));
  const step = [1, 2, 2.5, 5, 10].map((m) => m * mag).find((s) => s >= step0);
  const out = [];
  for (let v = Math.ceil(min / step) * step; v <= max + 1e-9; v += step) out.push(+v.toFixed(10));
  return out;
}

/**
 * opts: {
 *   series: [{name, color, points:[{x,y}], dash?, dots?, hollow?, line?}],
 *   xLabel, yLabel, xDomain?, yDomain?, xReverse?, band?:{y0,y1,label}, vline?:{x,label},
 *   annotations?: [{x,y,text}], fmtX, fmtY, empty
 * }
 */
export function lineChart(container, opts) {
  container.innerHTML = '';
  const W = container.clientWidth || 420;
  const H = container.clientHeight || 220;
  const m = { l: 46, r: 12, t: opts.series.length > 1 && W < 520 ? 42 : 26, b: 34 };
  const svg = el('svg', { viewBox: `0 0 ${W} ${H}`, height: H, class: 'chart' }, container);
  const all = opts.series.flatMap((s) => s.points);
  if (!all.length) {
    el('text', { x: W / 2, y: H / 2, 'text-anchor': 'middle', class: 'empty' }, svg).textContent = opts.empty || 'No data yet';
    return;
  }
  const xd = opts.xDomain || [Math.min(...all.map((p) => p.x)), Math.max(...all.map((p) => p.x))];
  let yd = opts.yDomain || [Math.min(...all.map((p) => p.y)), Math.max(...all.map((p) => p.y))];
  if (!opts.yDomain) {
    const pad = (yd[1] - yd[0]) * 0.08 || 1;
    yd = [yd[0] - pad, yd[1] + pad];
  }
  const sx = (x) => {
    const f = (x - xd[0]) / (xd[1] - xd[0] || 1);
    return m.l + (opts.xReverse ? 1 - f : f) * (W - m.l - m.r);
  };
  const sy = (y) => H - m.b - ((y - yd[0]) / (yd[1] - yd[0] || 1)) * (H - m.t - m.b);
  const fx = opts.fmtX || ((v) => v);
  const fy = opts.fmtY || ((v) => v);

  // grid + axes
  for (const t of niceTicks(yd[0], yd[1], 4)) {
    el('line', { x1: m.l, x2: W - m.r, y1: sy(t), y2: sy(t), class: 'grid' }, svg);
    el('text', { x: m.l - 6, y: sy(t) + 3, 'text-anchor': 'end', class: 'tick' }, svg).textContent = fy(t);
  }
  const xt = opts.xTicks || niceTicks(xd[0], xd[1], 5);
  for (const t of xt) el('text', { x: sx(t), y: H - m.b + 14, 'text-anchor': 'middle', class: 'tick' }, svg).textContent = fx(t);
  el('line', { x1: m.l, x2: W - m.r, y1: H - m.b, y2: H - m.b, class: 'axis' }, svg);
  el('text', { x: (m.l + W - m.r) / 2, y: H - 4, 'text-anchor': 'middle', class: 'axlabel' }, svg).textContent = opts.xLabel || '';
  el('text', { x: 10, y: m.t - 10, class: 'axlabel' }, svg).textContent = opts.yLabel || '';

  if (opts.band) {
    const y0 = sy(opts.band.y1), y1 = sy(opts.band.y0);
    el('rect', { x: m.l, y: y0, width: W - m.l - m.r, height: Math.max(1, y1 - y0), class: 'band' }, svg);
    el('text', { x: W - m.r - 4, y: y0 - 4, 'text-anchor': 'end', class: 'bandlabel' }, svg).textContent = opts.band.label;
  }
  if (opts.vline) {
    el('line', { x1: sx(opts.vline.x), x2: sx(opts.vline.x), y1: m.t, y2: H - m.b, class: 'vline' }, svg);
    el('text', { x: sx(opts.vline.x) + 4, y: m.t + 10, class: 'bandlabel' }, svg).textContent = opts.vline.label;
  }

  for (const s of opts.series) {
    const pts = [...s.points].sort((a, b) => a.x - b.x);
    if (s.line !== false && pts.length > 1) {
      el('path', {
        d: pts.map((p, i) => `${i ? 'L' : 'M'}${sx(p.x).toFixed(1)},${sy(p.y).toFixed(1)}`).join(''),
        fill: 'none', stroke: s.color, 'stroke-width': 2, 'stroke-dasharray': s.dash || '', 'stroke-linejoin': 'round',
      }, svg);
    }
    if (s.dots) {
      for (const p of pts) {
        el('circle', {
          cx: sx(p.x), cy: sy(p.y), r: 4.5,
          fill: s.hollow ? 'var(--surface-1)' : s.color, stroke: s.hollow ? s.color : 'var(--surface-1)', 'stroke-width': 2,
        }, svg);
      }
    }
  }
  for (const a of opts.annotations || []) {
    el('text', { x: sx(a.x), y: sy(a.y) - 6, 'text-anchor': 'middle', class: 'annot' }, svg).textContent = a.text;
  }

  // legend (>=2 series)
  if (opts.series.length > 1) {
    let lx = m.l + 4;
    const lg = el('g', {}, svg);
    for (const s of opts.series) {
      el('rect', { x: lx, y: 6, width: 10, height: 3, rx: 1.5, fill: s.color }, lg);
      const t = el('text', { x: lx + 14, y: 11, class: 'legend' }, lg);
      t.textContent = s.name;
      lx += 22 + s.name.length * 6.2;
    }
    lg.setAttribute('transform', `translate(${Math.max(0, W - m.r - lx)},0)`);
  }

  // hover layer
  const cross = el('line', { y1: m.t, y2: H - m.b, class: 'cross', visibility: 'hidden' }, svg);
  const tip = document.createElement('div');
  tip.className = 'tip';
  container.appendChild(tip);
  const hit = el('rect', { x: m.l, y: m.t, width: W - m.l - m.r, height: H - m.t - m.b, fill: 'transparent' }, svg);
  hit.addEventListener('mousemove', (ev) => {
    const r = svg.getBoundingClientRect();
    const px = ev.clientX - r.left;
    let bestX = null, bd = Infinity;
    for (const p of all) {
      const d = Math.abs(sx(p.x) - px);
      if (d < bd) { bd = d; bestX = p.x; }
    }
    cross.setAttribute('x1', sx(bestX));
    cross.setAttribute('x2', sx(bestX));
    cross.setAttribute('visibility', 'visible');
    const rows = opts.series
      .map((s) => {
        const p = s.points.reduce((b, q) => (Math.abs(q.x - bestX) < Math.abs(b.x - bestX) ? q : b), s.points[0]);
        return p ? `<div><i style="background:${s.color}"></i>${s.name}: <b>${fy(p.y)}</b></div>` : '';
      })
      .join('');
    tip.innerHTML = `<div class="tiph">${opts.xLabel}: ${fx(bestX)}</div>${rows}`;
    tip.style.display = 'block';
    const left = Math.min(sx(bestX) + 12, W - 170);
    tip.style.left = `${left}px`;
    tip.style.top = `${m.t}px`;
  });
  hit.addEventListener('mouseleave', () => {
    cross.setAttribute('visibility', 'hidden');
    tip.style.display = 'none';
  });
}
