"use strict";
/* Design-page kit, version 1. Helpers that draw figures from the tables in facts.js. No libraries and no build, so
   the page opens from disk. A page's own figures go in app.js; leave this file as it came. */
const Kit = (() => {
  const $ = (s, r = document) => r.querySelector(s);
  const $$ = (s, r = document) => [...r.querySelectorAll(s)];
  const esc = t => String(t).replace(/[&<>"']/g, ch => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" })[ch]);
  /* text from facts.js: `backticks` become code, and nothing else is markup. Wrap text that holds a backtick of
     its own, such as a real message, in ``double backticks``. */
  const md = t => esc(t).replace(/``(.+?)``|`([^`]+)`/g, (m, two, one) => `<code>${two ?? one}</code>`);
  const press = (btns, on) => btns.forEach(b => b.setAttribute("aria-pressed", String(b === on)));
  /* clicks, and Enter or Space, on the elements inside `el` that carry `attr` */
  const pickable = (el, attr, fn) => {
    const hit = e => e.target.closest(`[${attr}]`);
    el.addEventListener("click", e => { const g = hit(e); if (g) fn(g.getAttribute(attr), g); });
    el.addEventListener("keydown", e => { const g = hit(e); if (g && g.tagName !== "BUTTON" && (e.key === "Enter" || e.key === " ")) { e.preventDefault(); fn(g.getAttribute(attr), g); } });
  };

  /* Arrows drawn over a box of HTML elements. `edges` is a list of [from, to, opts]; from and to are elements or
     selectors inside `box`, and opts may give a role, a label, dash: true, or leave: "v". An arrow leaves sideways and arrives
     from above or below when the two ends sit in different rows, and arrows that meet one side of one box are
     spread apart. With leave: "v" it leaves from above or below and arrives sideways instead, which is the way
     round a box that the first shape would run behind. A second call on the same box adds its arrows to the
     first. The box needs position: relative. */
  let marks = 0;
  function wires(box, edges) {
    let svg = $(":scope > svg.wires", box);
    if (svg) { svg.edges.push(...edges); svg.draw(); return svg.draw; }
    box.insertAdjacentHTML("beforeend", `<svg class="wires" aria-hidden="true"></svg>`);
    svg = $(":scope > svg.wires", box);
    svg.edges = edges = [...edges];
    const draw = () => {
      const o = box.getBoundingClientRect();
      const at = e => { const r = (typeof e === "string" ? $(e, box) : e).getBoundingClientRect(); return { l: r.left - o.left, r: r.right - o.left, t: r.top - o.top, b: r.bottom - o.top, x: r.left - o.left + r.width / 2, y: r.top - o.top + r.height / 2, h: r.height }; };
      /* work out each arrow's shape, then spread the arrows that meet one side of one box so none hides another */
      const sides = new Map(), slot = (el, side, i) => { const k = sides.get(el) || sides.set(el, {}).get(el); (k[side] = k[side] || []).push(i); return [el, side]; };
      const el = e => (typeof e === "string" ? $(e, box) : e);
      const routes = edges.map(([from, to, opt = {}], i) => {
        const A = el(from), B = el(to), a = at(A), b = at(B), down = b.y > a.y;
        if (Math.abs(a.y - b.y) < Math.min(a.h, b.h) / 2) return { kind: "h", a, b, opt, ends: [] };
        if (b.x > a.l && b.x < a.r) return { kind: "v", a, b, opt, down, ends: [slot(A, down ? "b" : "t", i), slot(B, down ? "t" : "b", i)] };
        if (opt.leave === "v") return { kind: "r", a, b, opt, down, ends: [slot(A, down ? "b" : "t", i)] };
        return { kind: "l", a, b, opt, down, ends: [slot(B, down ? "t" : "b", i)] };
      });
      const shift = (r, i) => Math.max(0, ...r.ends.map(([e, side]) => sides.get(e)[side].length)) < 2 ? 0
        : r.ends.map(([e, side]) => { const g = sides.get(e)[side]; return (g.indexOf(i) - (g.length - 1) / 2) * 22; }).sort((p, q) => Math.abs(q) - Math.abs(p))[0];
      svg.innerHTML = routes.map(({ kind, a, b, opt, down }, i) => {
        const gap = 4, id = `w${marks++}`, x = (kind === "r" ? a.x : b.x) + (kind === "h" ? 0 : shift(routes[i], i));
        const pts = kind === "h" ? (b.x > a.x ? [[a.r + gap, a.y], [b.l - gap, a.y]] : [[a.l - gap, a.y], [b.r + gap, a.y]])
          : kind === "v" ? (down ? [[x, a.b + gap], [x, b.t - gap]] : [[x, a.t - gap], [x, b.b + gap]])
          : kind === "r" ? [[x, down ? a.b + gap : a.t - gap], [x, b.y], [b.x > a.x ? b.l - gap : b.r + gap, b.y]]
          : [[b.x > a.x ? a.r + gap : a.l - gap, a.y], [x, a.y], [x, down ? b.t - gap : b.b + gap]];
        const d = pts.map((p, i) => (i ? "L" : "M") + p.map(n => Math.round(n * 10) / 10).join(" ")).join("");
        const role = opt.role ? ` data-role="${esc(opt.role)}"` : "", mid = pts[Math.floor((pts.length - 1) / 2)], end = pts[Math.floor((pts.length - 1) / 2) + 1];
        return `<marker id="${id}" viewBox="0 0 8 8" refX="7" refY="4" markerWidth="7" markerHeight="7" markerUnits="userSpaceOnUse" orient="auto"><path d="M0 .5L8 4L0 7.5z"${role}/></marker>`
          + `<path d="${d}"${role} marker-end="url(#${id})"${opt.dash ? ' stroke-dasharray="4 3"' : ""}/>`
          + (opt.label ? `<text x="${(mid[0] + end[0]) / 2 + (mid[0] === end[0] ? 7 : 0)}" y="${(mid[1] + end[1]) / 2 - (mid[0] === end[0] ? -4 : 6)}" text-anchor="${mid[0] === end[0] ? "start" : "middle"}">${esc(opt.label)}</text>` : "");
      }).join("");
    };
    svg.draw = draw;
    new ResizeObserver(draw).observe(box);
    draw();
    return draw;
  }

  /* Steps drawn in the lane where each one happens, with the things they read and write.
       lanes:  [{ id, title, note?, where?, role? }]   one row each, top to bottom
       steps:  [{ id, short: [line one, line two], lane, col?, where?, role? }]   in order; col defaults to its place
       things: [{ id, label: [line one, line two], lane, col, role? }]   optional: a file, a table, an outside system
       edges:  [[fromId, toId, { role?, label?, dash? }]]   optional, between steps and things
     Each step is joined to the next unless chain is false. A step or thing takes its lane's role unless it names
     its own. A step is a <button data-step="ID">, so Kit.stepper finds it, and app.js can add to it afterwards.
     The box's aria-label is written from the rows unless the HTML already gives one. */
  function lanes(box, { lanes, steps, things = [], edges = [], chain = true }) {
    const row = id => { const i = lanes.findIndex(l => l.id === id); if (i < 0) throw new Error(`lane ${id} is not in lanes`); return i + 1; };
    const cols = Math.max(...steps.map((s, i) => s.col || i + 1), ...things.map(t => t.col));
    const attr = (x, l) => { const role = x.role || l.role; return role ? ` data-role="${esc(role)}"` : ""; };
    box.classList.add("lanes");
    box.setAttribute("role", "group");
    if (!box.hasAttribute("aria-label")) box.setAttribute("aria-label", `${steps.length} steps. ` + steps.map((s, i) => `${i + 1}: ${s.title || s.short.join(" ")}, ${s.where || lanes[row(s.lane) - 1].where || lanes[row(s.lane) - 1].title}.`).join(" "));
    box.style.setProperty("--cols", cols + 1);
    box.style.gridTemplateColumns = `minmax(0,.95fr) repeat(${cols},minmax(0,1fr))`;
    box.innerHTML = lanes.map((l, i) => `<div class="lane"${attr({}, l)} style="grid-row:${i + 1}"><b>${esc(l.title)}</b>${l.note ? `<small>${md(l.note)}</small>` : ""}</div>`).join("")
      + steps.map((s, i) => {
        const l = lanes[row(s.lane) - 1];
        return `<button class="node" data-step="${esc(s.id)}"${attr(s, l)} style="grid-row:${row(s.lane)};grid-column:${(s.col || i + 1) + 1}"><i>${i + 1}</i><b>${esc(s.short[0])}</b><span>${esc(s.short[1] || "")}</span></button><span class="where">${md(s.where || l.where || l.title)}</span>`;
      }).join("")
      + things.map(t => `<div class="thing" data-thing="${esc(t.id)}"${attr(t, lanes[row(t.lane) - 1])} style="grid-row:${row(t.lane)};grid-column:${t.col + 1}"><b>${md(t.label[0])}</b><span>${md(t.label[1] || "")}</span></div>`).join("");
    const el = id => `[data-step="${id}"],[data-thing="${id}"]`;
    const list = () => box.classList.toggle("list", box.clientWidth < 92 * (cols + 1));
    new ResizeObserver(list).observe(box);
    list();
    wires(box, [...(chain ? steps.slice(1).map((s, i) => [steps[i].id, s.id]) : []), ...edges].map(([a, b, o]) => [el(a), el(b), o]));
  }

  /* Back, Next and Play over a list of steps, with one caption panel that answers the same questions for each.
       fig: a <figure class="fig"> holding .fig-bar > .t, [data-go=back], [data-go=next], optionally [data-go=play],
            elements with data-step="ID", and a <figcaption>, whose height the stepper keeps at its tallest step's
       steps: [{ id, title, ...answers }]
       questions: [[heading, key], ...]   the caption shows step[key] under each heading
       onShow(step, index): optional, for anything else the figure changes with the step */
  function stepper(fig, { steps, questions, onShow, start = 0, playMs = 1700 }) {
    const title = $(".fig-bar .t", fig), cap = $("figcaption", fig), go = k => $(`[data-go=${k}]`, fig);
    let cur = -1, timer = 0;
    cap.setAttribute("aria-live", "polite");
    const panel = s => `<dl class="steps" style="--q:${questions.length - 1}">${questions.filter(([, key]) => s[key]).map(([h, key]) => `<div><dt>${esc(h)}</dt><dd>${md(s[key])}</dd></div>`).join("")}</dl>`;
    /* keep the caption as tall as its tallest step at this width, so the page does not jump between steps */
    let fitted = 0;
    const fit = () => {
      if (cap.clientWidth === fitted) return;
      fitted = cap.clientWidth;
      const probe = cap.cloneNode(false);
      probe.removeAttribute("aria-live");
      probe.style.cssText = `position:absolute;visibility:hidden;min-height:0;width:${cap.offsetWidth}px`;
      fig.append(probe);
      cap.style.minHeight = Math.max(...steps.map(s => { probe.innerHTML = panel(s); return probe.offsetHeight; })) + "px";
      probe.remove();
    };
    const show = (i, upto = steps.length) => {
      cur = Math.max(0, Math.min(steps.length - 1, i));
      const s = steps[cur];
      title.textContent = `Step ${cur + 1} of ${steps.length}: ${s.title}`;
      $$("[data-step]", fig).forEach(n => { const k = steps.findIndex(t => t.id === n.dataset.step); n.setAttribute("aria-pressed", String(k === cur)); n.classList.toggle("later", k > upto); });
      cap.innerHTML = panel(s);
      if (go("back")) go("back").disabled = cur === 0;
      if (go("next")) go("next").disabled = cur === steps.length - 1;
      if (onShow) onShow(s, cur);
    };
    const pick = i => { clearTimeout(timer); show(i); };
    pickable(fig, "data-step", id => pick(steps.findIndex(s => s.id === id)));
    if (go("back")) go("back").onclick = () => pick(cur - 1);
    if (go("next")) go("next").onclick = () => pick(cur + 1);
    if (go("play")) go("play").onclick = () => { clearTimeout(timer); const run = i => { show(i, i); if (i < steps.length - 1) timer = setTimeout(() => run(i + 1), playMs); else show(i); }; run(0); };
    new ResizeObserver(fit).observe(cap);
    fit();
    show(start);
    return { show: pick, get index() { return cur; } };
  }

  /* contents: mark the section being read, and copy the header's colour key into the rail so it is written once.
     Call once, after the sections exist. */
  function toc(nav = $("#toc")) {
    const key = $("header .key"), rail = $(".rail .key");
    if (key && rail) rail.innerHTML = key.innerHTML;
    const io = new IntersectionObserver(es => es.forEach(e => {
      if (!e.isIntersecting) return;
      $$("a", nav).forEach(a => a.classList.toggle("on", a.hash === "#" + e.target.id));
      const a = $("a.on", nav), bar = nav.closest(".rail");
      if (a && bar && bar.scrollWidth > bar.clientWidth) bar.scrollTo({ left: a.offsetLeft - bar.clientWidth / 2 + a.offsetWidth / 2 });
    }), { rootMargin: "-25% 0px -65% 0px" });
    $$("main section[id]").forEach(s => io.observe(s));
  }

  /* every "made_up" note in the facts, in the order written, each once */
  function madeUp(facts) {
    const out = [];
    const walk = n => { if (Array.isArray(n)) n.forEach(walk); else if (n && typeof n === "object") { if (typeof n.made_up === "string" && !out.includes(n.made_up)) out.push(n.made_up); Object.values(n).forEach(walk); } };
    walk(facts);
    return out;
  }
  /* the footer: what the page describes, and which of its examples are invented */
  function footer(el, facts) {
    const p = facts.page, made = madeUp(facts);
    el.innerHTML = `This page describes ${esc(p.system)} ${esc(p.version)}, ${p.commit ? `checked against commit <code>${esc(p.commit)}</code>` : "not yet checked against a commit"}. `
      + (made.length ? `Made up for illustration: ${made.map(md).join("; ")}. Everything else comes from the source.` : "Nothing on it is made up.");
  }

  /* For a drawing that has to be SVG, such as a chart. Draw at one unit per pixel and redraw on resize with watch;
     SVG text does not wrap, so keep every label short and measure nothing by eye. */
  const svg = {
    text: (x, y, t, cls = "", anchor = "start") => `<text x="${x}" y="${y}" class="${cls}" text-anchor="${anchor}">${esc(t)}</text>`,
    rect: (x, y, w, h, role = "", r = 7) => `<rect x="${x}" y="${y}" width="${Math.max(0, w)}" height="${h}" rx="${r}"${role ? ` data-role="${role}"` : ""} style="fill:var(--c-bg,var(--raise));stroke:var(--c,var(--line2));stroke-width:1.25"/>`,
    watch: (el, draw) => { new ResizeObserver(() => draw(el.parentElement.clientWidth)).observe(el.parentElement); draw(el.parentElement.clientWidth); },
  };

  return { $, $$, esc, md, press, pickable, wires, lanes, stepper, toc, madeUp, footer, svg };
})();
