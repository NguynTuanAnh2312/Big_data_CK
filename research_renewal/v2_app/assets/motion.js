// Motion layer of the V2 dashboard (see assets/app.css). Installed once per browser tab by ui.motion().
// - page entrance: html.v2-enter for ~1.2 s on first load and on every page switch;
// - charts and diagrams: hidden until they scroll into view, then animated once (data-v2 armed -> play -> done);
// - KPI tiles: numbers count up when first seen, and roll from the old to the new value when a filter changes.
// Nothing here changes data: the final text of every KPI is exactly what Streamlit rendered. Motion is skipped when the
// viewer prefers reduced motion or switched "Hiệu ứng chuyển động" off (ui.motion writes --v2-motion: 0).
(() => {
  if (window.__v2motion) return;
  window.__v2motion = true;
  const root = document.documentElement;
  // '' until the stylesheet from ui.motion() has arrived: then nothing is decided yet (the next DOM change re-scans)
  const flag = () => getComputedStyle(root).getPropertyValue('--v2-motion').trim();
  const enabled = () => flag() === '1' && !window.matchMedia('(prefers-reduced-motion: reduce)').matches;

  // ---------------------------------------------------------------- page entrance
  let path = null, enterTimer = null;
  function pageEntrance() {
    if (location.pathname === path) return;
    path = location.pathname;
    if (!enabled()) return;
    root.classList.remove('v2-enter');
    void root.offsetWidth;            // restart the animation
    root.classList.add('v2-enter');
    clearTimeout(enterTimer);
    enterTimer = setTimeout(() => root.classList.remove('v2-enter'), 1300);
  }

  // ---------------------------------------------------------------- charts and diagrams
  const seen = new IntersectionObserver(entries => {
    for (const e of entries) {
      if (!e.isIntersecting) continue;
      seen.unobserve(e.target);
      play(e.target);
    }
  }, { rootMargin: '0px 0px -10% 0px', threshold: 0 });

  function arm(el) {
    if (el.dataset.v2) return;
    if (!enabled()) { el.dataset.v2 = 'done'; return; }
    el.dataset.v2 = 'armed';
    seen.observe(el);
    setTimeout(() => { if (el.dataset.v2 === 'armed' && !el.isConnected) seen.unobserve(el); }, 60000);
  }

  function play(el, tries = 0) {
    const isChart = el.classList.contains('stPlotlyChart');
    const ready = isChart ? el.querySelector('svg.main-svg .overplot, svg.main-svg .treemaplayer .slice, svg.main-svg .sunburstlayer .slice')
                          : el.querySelector('g.node');
    if (!ready) {                      // Plotly draws asynchronously after the element mounts
      if (tries < 100) requestAnimationFrame(() => play(el, tries + 1));
      else el.dataset.v2 = 'done';
      return;
    }
    try { isChart ? prepareChart(el) : prepareDiagram(el); } catch (err) { /* animation is decoration: never block the chart */ }
    el.dataset.v2 = 'play';
    setTimeout(() => {
      el.dataset.v2 = 'done';
      // edges were drawn with pathLength=1; restore real lengths so a flowing dash pattern (app.css v2flow) has its pixel size
      if (!isChart) el.querySelectorAll('g.edge path[pathLength]').forEach(p => p.removeAttribute('pathLength'));
    }, 2600);
  }

  function prepareChart(pc) {
    // Plotly keeps its calcdata on the DOM (d3 __data__): the trace says the orientation, each point its signed size,
    // so every bar grows from its own base, also for negative and stacked bars.
    pc.querySelectorAll('.barlayer .trace.bars').forEach(g => {
      const cd = g.__data__;
      const trace = cd && cd[0] && cd[0].trace;
      const horizontal = !!trace && trace.orientation === 'h';
      const points = g.querySelectorAll('.point');
      const step = Math.min(30, 420 / Math.max(points.length, 1));
      points.forEach((pt, j) => {
        const d = pt.__data__;
        const neg = d && Number.isFinite(d.s) && d.s < 0;
        pt.style.setProperty('--v2-d', Math.round(j * step) + 'ms');
        const p = pt.querySelector('path');
        if (!p) return;
        p.classList.add(horizontal ? 'v2-gx' : 'v2-gy');
        p.style.transformOrigin = horizontal ? (neg ? 'right center' : 'left center') : (neg ? 'center top' : 'center bottom');
      });
    });
    const slices = pc.querySelectorAll('.treemaplayer .slice');
    slices.forEach((s, j) => s.style.setProperty('--v2-d', Math.round(Math.min(j * 12, 500)) + 'ms'));
    const rings = pc.querySelectorAll('.sunburstlayer .slice');
    rings.forEach((s, j) => s.style.setProperty('--v2-d', Math.round(Math.min(j * 7, 700)) + 'ms'));
  }

  function prepareDiagram(svg) {
    const nodes = svg.querySelectorAll('g.node');
    const step = Math.min(70, 700 / Math.max(nodes.length, 1));
    nodes.forEach((n, j) => n.style.setProperty('--v2-d', Math.round(j * step) + 'ms'));
    svg.querySelectorAll('g.edge').forEach((e, j) => {
      e.style.setProperty('--v2-d', Math.round(150 + j * step) + 'ms');
      const p = e.querySelector('path');
      if (p) p.setAttribute('pathLength', '1');
    });
  }

  // ---------------------------------------------------------------- KPI count-up
  // Vietnamese numbers: 4.367 · 1.725,0 · 0,75 · −0,012. Not inside words (L0, H1, NB29) and never in dates or times.
  // (No lookbehind: Streamlit passes this file through DOMPurify, which drops a script whose text has "<" + "!".)
  const NUM = /(^|[^\p{L}\d_.,])([-−]?)(\d{1,3}(?:\.\d{3})+|\d+)(?:,(\d+))?(?![\p{L}\d_])/gu;
  const SKIP = /\d[\/:]\d|[⁰¹²³⁴⁵⁶⁷⁸⁹⁻·]|\d[eE][-+]?\d/;
  function parse(text) {
    if (!text || SKIP.test(text)) return null;
    const parts = [];
    let last = 0, m;
    NUM.lastIndex = 0;
    while ((m = NUM.exec(text))) {
      const start = m.index + m[1].length;
      parts.push(text.slice(last, start));
      const sign = m[2], intPart = m[3], dec = m[4] || '';
      const value = Number(intPart.replace(/\./g, '') + (dec ? '.' + dec : '')) * (sign ? -1 : 1);
      parts.push({ value, sign, decimals: dec.length, grouped: intPart.includes('.') });
      last = m.index + m[0].length;
    }
    parts.push(text.slice(last));
    const nums = parts.filter(p => typeof p === 'object');
    return nums.length && nums.length <= 3 ? { parts, nums } : null;
  }
  function format(n, v) {
    const neg = v < 0 && n.sign;
    const fixed = Math.abs(v).toFixed(n.decimals);
    let [i, d] = fixed.split('.');
    if (n.grouped || Math.abs(n.value) >= 10000) i = i.replace(/\B(?=(\d{3})+(?!\d))/g, '.');
    return (neg ? n.sign : '') + i + (d ? ',' + d : '');
  }
  function render(p, values) {
    let k = 0;
    return p.parts.map(x => (typeof x === 'object' ? format(x, values[k++]) : x)).join('');
  }
  function textNode(el) {
    const w = document.createTreeWalker(el, NodeFilter.SHOW_TEXT, { acceptNode: n => (n.nodeValue.trim() ? 1 : 3) });
    const first = w.nextNode();
    return first && !w.nextNode() ? first : null;   // only a single plain text node is safe to animate
  }
  function write(mv, node, text) { mv.__v2last = text; node.nodeValue = text; }
  const ease = t => 1 - Math.pow(1 - t, 3);

  function roll(mv, target, from, ms = 900) {
    const node = textNode(mv), p = parse(target);
    cancelAnimationFrame(mv.__v2raf);
    if (!node || !p || !from || from.length !== p.nums.length) { mv.__v2last = target; return; }
    const to = p.nums.map(n => n.value);
    const t0 = performance.now();
    const tick = now => {
      if (!node.isConnected || mv.__v2target !== target) return;
      const t = Math.min(1, (now - t0) / ms);
      if (t >= 1) { write(mv, node, target); return; }
      write(mv, node, render(p, to.map((v, i) => from[i] + (v - from[i]) * ease(t))));
      mv.__v2raf = requestAnimationFrame(tick);
    };
    mv.__v2raf = requestAnimationFrame(tick);
  }

  const kpiSeen = new IntersectionObserver(entries => {
    for (const e of entries) {
      if (!e.isIntersecting) continue;
      kpiSeen.unobserve(e.target);
      const mv = e.target, p = parse(mv.__v2target);
      if (p) roll(mv, mv.__v2target, p.nums.map(() => 0), 1000);
    }
  }, { rootMargin: '0px 0px -5% 0px', threshold: 0 });

  function scanKpis() {
    // st.metric values, and numbers marked data-v2-count in hand-written HTML (home hero)
    document.querySelectorAll('[data-testid="stMetricValue"], [data-v2-count]').forEach(mv => {
      const text = mv.textContent;
      if (text === mv.__v2last) return;                // our own frame, or nothing changed
      const shown = mv.__v2last;
      const first = mv.__v2target === undefined;
      mv.__v2target = text;
      const p = parse(text), node = textNode(mv);
      if (!enabled() || !p || !node) { mv.__v2last = text; return; }
      if (first) {                                      // count up from zero once it is on screen
        write(mv, node, render(p, p.nums.map(() => 0)));
        kpiSeen.observe(mv);
        return;
      }
      const before = parse(shown);
      roll(mv, text, before ? before.nums.map(n => n.value) : p.nums.map(() => 0), 700);
    });
  }

  // ---------------------------------------------------------------- watch the app
  function scan() {
    if (!flag()) return;
    pageEntrance();
    document.querySelectorAll('.stPlotlyChart:not([data-v2])').forEach(arm);
    document.querySelectorAll('[data-testid="stGraphVizChart"] svg:not([data-v2])').forEach(arm);
    scanKpis();
  }
  let pending = null;
  new MutationObserver(() => {
    if (pending) return;
    pending = setTimeout(() => { pending = null; scan(); }, 60);
  }).observe(document.body, { childList: true, subtree: true, characterData: true });
  scan();
})();
