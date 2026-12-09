"use strict";
/* Figures for the etl-framework design page. Every figure draws from FACTS in facts.js using helpers from kit.js. */
{
const { $, $$, esc, md, press, pickable } = Kit;

/* 1. Run lifecycle (lanes + stepper + 3-mode switch: Dry run, Publish, Resume) */
{
  const fig = $("#run figure");
  const host = $("#runfig");
  const title = $(".fig-bar .t", fig);
  const cap = $("figcaption", fig);
  const noteEl = $("#run-mode-note");
  const modeBtns = $$("#run-modes button");
  const go = k => $(`[data-go=${k}]`, fig);
  const questions = [
    ["What happens", "what"],
    ["Who runs it", "who"],
    ["If it fails", "fail"],
    ["What it writes", "writes"],
  ];

  let activeMode = "publish";
  let steps = [];
  let cur = 0;
  let timer = 0;

  const panel = s => `<dl class="steps" style="--q:${questions.length - 1}">${questions
    .filter(([, key]) => s[key])
    .map(([h, key]) => `<div><dt>${esc(h)}</dt><dd>${md(s[key])}</dd></div>`)
    .join("")}</dl>`;

  const fit = () => {
    if (!steps.length || !cap.offsetWidth) return;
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
    $$("[data-step]", host).forEach(n => {
      const k = steps.findIndex(t => t.id === n.dataset.step);
      n.setAttribute("aria-pressed", String(k === cur));
      n.classList.toggle("later", k > upto);
    });
    cap.innerHTML = panel(s);
    if (go("back")) go("back").disabled = cur === 0;
    if (go("next")) go("next").disabled = cur === steps.length - 1;
  };

  const pick = i => { clearTimeout(timer); show(i); };

  const setMode = key => {
    clearTimeout(timer);
    activeMode = key;
    const mode = FACTS.run.modes[key];
    steps = mode.steps;
    press(modeBtns, modeBtns.find(b => b.dataset.mode === key));
    noteEl.innerHTML = md(mode.note);
    host.innerHTML = `<div class="run-canvas"></div>`;
    Kit.lanes($(".run-canvas", host), { lanes: FACTS.run.lanes, steps: mode.steps, things: mode.things, edges: mode.edges });
    fit();
    show(0);
  };

  pickable(host, "data-step", id => {
    const idx = steps.findIndex(s => s.id === id);
    if (idx >= 0) pick(idx);
  });
  modeBtns.forEach(b => { b.onclick = () => setMode(b.dataset.mode); });
  go("back").onclick = () => pick(cur - 1);
  go("next").onclick = () => pick(cur + 1);
  go("play").onclick = () => {
    clearTimeout(timer);
    const playStep = i => {
      show(i, i);
      if (i < steps.length - 1) timer = setTimeout(() => playStep(i + 1), 1700);
      else show(i);
    };
    playStep(0);
  };
  new ResizeObserver(fit).observe(cap);
  cap.setAttribute("aria-live", "polite");
  setMode(activeMode);
}

/* 2. Job anatomy (worked example on src/etl_framework/example + contract table) */
{
  const fx = FACTS.job.fixture;
  const closedChk = $("#job-closed");
  const unlistedChk = $("#job-unlisted");
  const posBody = $("#job-pos tbody");
  const actBody = $("#job-act tbody");
  const statusEl = $("#job-status");
  const capEl = $("#job-cap");
  $("#job-title").innerHTML = md(`Example job on its fixture (\`${fx.interval}\`)`);
  $("#job-strip").innerHTML = FACTS.job.strip.map(s => `<li data-role="${esc(s.role)}"><b>${md(s.title)}</b>${md(s.text)}</li>`).join("");
  const posOut = FACTS.job.outputs.find(o => o.name === "positions");
  const actOut = FACTS.job.outputs.find(o => o.name === "activity");
  if (posOut) $("#job-pos-tag").textContent = posOut.write_tag;
  if (actOut) $("#job-act-tag").textContent = actOut.write_tag;
  $("#job-code").textContent = FACTS.job.snippet.code;
  $("#job-file").textContent = FACTS.job.snippet.file;

  const compute = () => {
    const includeClosed = closedChk.checked;
    const injectUnlisted = unlistedChk.checked;
    const acctMap = new Map(fx.accounts.map(a => [a.account_id, a]));
    const trades = injectUnlisted ? [...fx.trades, fx.extra_unlisted_trade] : [...fx.trades];

    const joined = trades.filter(t => acctMap.has(t.account_id)).map(t => ({ ...t, closed: acctMap.get(t.account_id).closed }));
    const kept = includeClosed ? joined : joined.filter(t => !t.closed);

    const posMap = new Map();
    const actMap = new Map();
    for (const t of kept) {
      const pk = `${t.trade_date}|${t.account_id}|${t.security_id}`;
      const signed = t.side === "BUY" ? t.quantity : -t.quantity;
      const notional = t.quantity * t.price;
      const p = posMap.get(pk) || { trade_date: t.trade_date, account_id: t.account_id, security_id: t.security_id, net_quantity: 0, gross_notional: 0, trades: 0, closed: t.closed };
      p.net_quantity += signed;
      p.gross_notional += notional;
      p.trades += 1;
      posMap.set(pk, p);

      const a = actMap.get(t.account_id) || { account_id: t.account_id, last_trade_date: t.trade_date, last_booked_at: t.booked_utc, closed: t.closed };
      if (t.trade_date > a.last_trade_date) a.last_trade_date = t.trade_date;
      if (t.booked_utc > a.last_booked_at) a.last_booked_at = t.booked_utc;
      actMap.set(t.account_id, a);
    }

    const positions = [...posMap.values()].sort((a, b) => `${a.trade_date}${a.account_id}${a.security_id}`.localeCompare(`${b.trade_date}${b.account_id}${b.security_id}`));
    const activity = [...actMap.values()].sort((a, b) => a.account_id.localeCompare(b.account_id));

    posBody.innerHTML = positions.map(p => `<tr${p.closed ? ' data-role="pure"' : ""}><td>${esc(p.trade_date)}</td><td><code>${esc(p.account_id)}</code></td><td><code>${esc(p.security_id)}</code></td><td class="n">${p.net_quantity.toFixed(4)}</td><td class="n">${p.gross_notional.toFixed(2)}</td><td class="n">${p.trades}</td></tr>`).join("");
    actBody.innerHTML = activity.map(a => `<tr${a.closed ? ' data-role="pure"' : ""}><td><code>${esc(a.account_id)}</code></td><td>${esc(a.last_trade_date)}</td><td><code>${esc(a.last_booked_at)}</code></td></tr>`).join("");

    const unknownCount = trades.filter(t => !acctMap.has(t.account_id)).length;
    if (unknownCount > 0) {
      statusEl.innerHTML = `<div class="say" data-role="bad">check: ${unknownCount} trades are in accounts the accounts table does not list\nstatus=failed  exit_code=5  side_effects=none</div>`;
      capEl.innerHTML = md("`job.check` returned a reason for unlisted account `A9`. The run stops at status `failed` (exit code 5) and writes nothing to `warehouse`, even with `--publish`.");
    } else {
      statusEl.innerHTML = `<div class="say">status=checked  exit_code=0  positions=${positions.length} rows  activity=${activity.length} rows</div>`;
      capEl.innerHTML = md(includeClosed
        ? "`Params.include_closed_accounts=true` keeps trade `T5` in closed account `A3`, adding 1 row to `daily_positions` and `account_activity` (`12:00` America/New_York converts to `17:00Z`)."
        : "`Params.include_closed_accounts=false` excludes trade `T5` in closed account `A3`. All 3 open-account positions and 2 activity rows pass `conform` and `job.check`.");
    }
  };

  closedChk.onchange = compute;
  unlistedChk.onchange = compute;
  compute();

  $("#contract tbody").innerHTML = FACTS.job.contract.map(r => `<tr>
    <td data-l="Export"><code>${esc(r.id)}</code></td>
    <td data-l="Kind"><span class="tag" data-role="${esc(r.role)}">${esc(r.kind)}</span></td>
    <td data-l="Required">${esc(r.required)}</td>
    <td data-l="Purpose">${md(r.purpose)}</td>
    <td data-l="Checks">${md(r.checks)}</td>
  </tr>`).join("");
}

/* 3. Typed rows, ADR 0001 dtypes, and conform error gallery */
{
  $("#dtype-table tbody").innerHTML = FACTS.rows.types.map(t => `<tr>
    <td data-l="Python"><code>${esc(t.python)}</code></td>
    <td data-l="Annotation">${md(t.annotation)}</td>
    <td data-l="Pandas dtype"><code>${esc(t.pandas)}</code></td>
    <td data-l="Arrow type"><code>${esc(t.arrow)}</code></td>
    <td data-l="MSSQL DDL"><code>${esc(t.mssql)}</code></td>
    <td data-l="Oracle DDL"><code>${esc(t.oracle)}</code></td>
  </tr>`).join("");

  const chipHost = $("#err-chips");
  const codeEl = $("#err-code");
  const sayEl = $("#err-say");
  const whyEl = $("#err-why");
  chipHost.innerHTML = FACTS.rows.errors.map(e => `<button class="chip" data-err="${esc(e.id)}" aria-pressed="false">${esc(e.label)}</button>`).join("");
  const btns = $$("button", chipHost);

  const pickErr = id => {
    const item = FACTS.rows.errors.find(e => e.id === id) || FACTS.rows.errors[0];
    press(btns, btns.find(b => b.dataset.err === item.id));
    codeEl.textContent = item.code;
    sayEl.textContent = item.message;
    whyEl.innerHTML = md(item.why);
  };
  btns.forEach(b => { b.onclick = () => pickErr(b.dataset.err); });
  pickErr(FACTS.rows.errors[0].id);
}

/* 4. Write modes and sink publishers */
{
  const mChips = $("#wm-chips");
  const mTitle = $("#wm-title");
  const mOps = $("#wm-ops");
  const mDetail = $("#wm-detail");
  const mCap = $("#wm-cap");
  mChips.innerHTML = FACTS.publish.modes.map(m => `<button class="chip" data-wm="${esc(m.id)}" aria-pressed="false">${esc(m.id)}</button>`).join("");
  const mBtns = $$("button", mChips);

  const pickMode = id => {
    const m = FACTS.publish.modes.find(x => x.id === id) || FACTS.publish.modes[0];
    press(mBtns, mBtns.find(b => b.dataset.wm === m.id));
    mTitle.textContent = m.syntax;
    mOps.innerHTML = m.ops.map(op => `<span class="op-pill" data-role="saved">${md(op)}</span>`).join("");
    mDetail.innerHTML = `
      <div><dt>Key declaration</dt><dd>${md(m.key_req)}</dd></div>
      <div><dt>Auto-retry safe</dt><dd><span class="tag">${m.retry_safe ? "retry_safe = true" : "retry_safe = false"}</span></dd></div>
      <div><dt>Rerun safety</dt><dd>${md(m.rerun_safe)}</dd></div>
      <div><dt>Ledger guard</dt><dd>${md(m.guard)}</dd></div>`;
    mCap.innerHTML = md(m.example);
  };
  mBtns.forEach(b => { b.onclick = () => pickMode(b.dataset.wm); });
  pickMode(FACTS.publish.modes[0].id);

  const sSeg = $("#sink-seg");
  const sTitle = $("#sink-title");
  const sDetail = $("#sink-detail");
  const sCap = $("#sink-cap");
  sSeg.innerHTML = FACTS.publish.sinks.map(s => `<button data-sink="${esc(s.id)}" aria-pressed="false">${esc(s.label)}</button>`).join("");
  const sBtns = $$("button", sSeg);

  const pickSink = id => {
    const s = FACTS.publish.sinks.find(x => x.id === id) || FACTS.publish.sinks[0];
    press(sBtns, sBtns.find(b => b.dataset.sink === s.id));
    sTitle.textContent = `${s.label} (${s.class_name})`;
    sDetail.innerHTML = `
      <div><dt>Targets and format</dt><dd>${md(s.formats)}</dd></div>
      <div><dt>Atomicity boundary</dt><dd>${md(s.atomicity)}</dd></div>
      <div><dt>Idempotency and ledger</dt><dd>${md(s.idempotency)}</dd></div>
      <div><dt>Retry safety rule</dt><dd>${md(s.retry_safe)}</dd></div>`;
    sCap.innerHTML = md(s.failure);
  };
  sBtns.forEach(b => { b.onclick = () => pickSink(b.dataset.sink); });
  pickSink(FACTS.publish.sinks[0].id);
}

/* 5. Snapshots, replay, resume, and RunRecord state machine */
{
  const tChips = $("#snap-tasks");
  const treeEl = $("#snap-tree");
  const tCap = $("#snap-task-cap");
  tChips.innerHTML = FACTS.snapshots.tasks.map(t => `<button class="chip" data-task="${esc(t.id)}" aria-pressed="false">${esc(t.label)}</button>`).join("");
  const tBtns = $$("button", tChips);

  const pickTask = id => {
    const task = FACTS.snapshots.tasks.find(t => t.id === id) || FACTS.snapshots.tasks[0];
    press(tBtns, tBtns.find(b => b.dataset.task === task.id));
    treeEl.innerHTML = FACTS.snapshots.files.map(f => {
      const w = task.writes.includes(f.id);
      const r = task.reads.includes(f.id);
      const attrs = w && r ? ' class="rw"' : w ? ' data-role="saved"' : r ? ' data-role="io"' : "";
      const badge = w && r ? `<span class="tag">reads and writes</span>`
        : w ? `<span class="tag" data-role="saved">writes</span>`
        : r ? `<span class="tag" data-role="io">reads</span>`
        : `<span class="tag">untouched</span>`;
      return `<li${attrs}><code>${esc(f.path)}</code>${badge}<small>${md(f.what)}</small></li>`;
    }).join("");
    tCap.innerHTML = md(task.note);
  };
  tBtns.forEach(b => { b.onclick = () => pickTask(b.dataset.task); });
  pickTask(FACTS.snapshots.tasks[0].id);

  const smHost = $("#snap-sm");
  const smCap = $("#snap-sm-cap");
  smHost.setAttribute("role", "group");
  smHost.setAttribute("aria-label", `RunRecord status transitions across ${FACTS.snapshots.states.map(s => s.label).join(", ")}.`);
  smHost.innerHTML = FACTS.snapshots.states.map(s => `<button class="sm-node" data-st="${esc(s.id)}" data-role="${esc(s.role)}" aria-pressed="false" style="grid-column:${s.col};grid-row:${s.row}">${esc(s.label)}</button>`).join("");
  const stBtns = $$(".sm-node", smHost);

  Kit.wires(smHost, FACTS.snapshots.transitions.map(([a, b, opt]) => [`[data-st="${a}"]`, `[data-st="${b}"]`, opt]));

  const pickState = id => {
    const st = FACTS.snapshots.states.find(s => s.id === id) || FACTS.snapshots.states[1];
    press(stBtns, stBtns.find(b => b.dataset.st === st.id));
    smCap.innerHTML = `<strong><code>${esc(st.label)}</code></strong>: ${md(st.note)}`;
  };
  pickable(smHost, "data-st", pickState);
  pickState("partial");
}

/* 6. Exit codes table and interactive AlertRouter simulator */
{
  $("#exit-table tbody").innerHTML = FACTS.exits.codes.map(c => `<tr>
    <td data-l="Code"><span class="tag"${c.role ? ` data-role="${esc(c.role)}"` : ""}>${esc(c.code)}</span></td>
    <td data-l="Outcome"><code>${esc(c.outcome)}</code></td>
    <td data-l="Exception">${md(c.exception)}</td>
    <td data-l="Side effects">${md(c.side_effects)}</td>
    <td data-l="Scheduler action">${md(c.scheduler)}</td>
    <td data-l="Recovery">${md(c.recover)}</td>
  </tr>`).join("");

  const sim = FACTS.exits.simulator;
  const defaultRouteEvents = new Set(sim.default_route_events);
  const selCode = $("#sim-code");
  const selTier = $("#sim-tier");
  const selAttempt = $("#sim-attempt");
  const chkDry = $("#sim-dry");
  const chkSla = $("#sim-sla");
  const chkRetry = $("#sim-retry");
  const verdictEl = $("#sim-verdict");
  const detailEl = $("#sim-detail");
  const capEl = $("#sim-cap");

  const fillSelect = (el, items) => {
    el.innerHTML = items.map(o => `<option value="${esc(o.value)}"${o.selected ? " selected" : ""}>${esc(o.label)}</option>`).join("");
  };
  fillSelect(selCode, sim.codes);
  fillSelect(selTier, sim.tiers);
  fillSelect(selAttempt, sim.attempts);

  const runSim = () => {
    const dryRun = chkDry.checked;
    const opt6 = selCode.querySelector('option[value="6"]');
    if (opt6) opt6.disabled = dryRun;
    if (dryRun && selCode.value === "6") selCode.value = "5";

    const code = Number(selCode.value);
    const tier = selTier.value;
    const attempt = Number(selAttempt.value);
    const maxAttempts = sim.max_attempts;
    const slaRisk = chkSla.checked;
    const retrySafe = chkRetry.checked;

    /* Mirrors alerts._event_for, _severity_for, AlertRouter.should_emit, and AlertRouter.targets with default AlertPolicy and default routes */
    const event = code === 0 ? "success"
      : code === 3 ? "not_ready"
      : code === 5 ? "check_failed"
      : "failure";
    const severity = event === "success" ? "info"
      : event === "not_ready" ? "warning"
      : tier === "critical" ? "critical" : "error";

    let emit = true;
    let reason = "Dispatched to every matching Slack and Email notifier.";
    if (dryRun) {
      emit = false;
      reason = "Suppressed because `dry_run=True` and `AlertPolicy.suppress_dry_run=True`.";
    } else if (event === "success") {
      emit = false;
      reason = "Suppressed because `AlertPolicy.notify_on_success=False`.";
    } else if (event === "not_ready") {
      if (slaRisk) {
        emit = true;
        reason = "`sla_risk=True` passes `should_emit`, yet `AlertRouter.targets` checks `DEFAULT_ROUTE_EVENTS` and returns no notifiers unless an `AlertRoute` explicitly includes `\"not_ready\"` in its `events`.";
      } else {
        emit = false;
        reason = "Suppressed because `NotReady` stays quiet until `sla_risk=True` or `notify_not_ready_after_attempt` is reached.";
      }
    } else if (code === 4 && retrySafe && attempt < maxAttempts) {
      emit = false;
      reason = `Suppressed because exit 4 is transient, \`retry_safe=True\`, and attempt ${attempt} is below \`max_attempts=${maxAttempts}\`.`;
    }

    const delivered = emit && defaultRouteEvents.has(event);
    const recoverCmd = code === 6 ? `etl resume ${sim.job} ${sim.run_id}` : `etl replay ${sim.job} ${sim.run_id}`;
    if (delivered && (severity === "critical" || severity === "error")) {
      verdictEl.setAttribute("data-role", "bad");
    } else {
      verdictEl.removeAttribute("data-role");
    }
    const headline = !emit ? "Alert suppressed"
      : delivered ? "Alert emitted and delivered"
      : "should_emit returns true, but default routes deliver to nobody";
    const targetsText = !emit
      ? "No HTTP webhook or SMTP call is made."
      : delivered
        ? "Slack Block Kit + `metadata.event_payload` JSON; Email plain-text + HTML with embedded runbook."
        : "No notifier is called with default routes (`targets()` returns `[]`). Add an `AlertRoute` whose `events` include `\"not_ready\"` to deliver.";

    verdictEl.innerHTML = `<b>${esc(headline)}</b>. ${md(reason)}`;
    detailEl.innerHTML = `
      <div><dt>Alert.event</dt><dd><code>${esc(event)}</code></dd></div>
      <div><dt>Alert.severity</dt><dd><code>${esc(severity)}</code></dd></div>
      <div><dt>Alert.recover_cmd</dt><dd><code>${esc(recoverCmd)}</code></dd></div>
      <div><dt>Slack and Email targets</dt><dd>${md(targetsText)}</dd></div>`;
    capEl.innerHTML = md(sim.caption);
  };

  [selCode, selTier, selAttempt, chkDry, chkSla, chkRetry].forEach(el => {
    el.onchange = runSim;
    el.oninput = runSim;
  });
  runSim();
}

/* 7. Manifest, Kustomize ConfigMap vs Secret split, and Asset URIs */
{
  const pChips = $("#man-chips");
  const pTitle = $("#man-title");
  const pSrcName = $("#man-src-name");
  const pSrcCode = $("#man-src-code");
  const pCm = $("#man-cm");
  const pSec = $("#man-sec");
  const pCap = $("#man-cap");
  pChips.innerHTML = FACTS.manifest.presets.map(p => `<button class="chip" data-man="${esc(p.id)}" aria-pressed="false">${esc(p.label)}</button>`).join("");
  const pBtns = $$("button", pChips);

  const pickPreset = id => {
    const p = FACTS.manifest.presets.find(x => x.id === id) || FACTS.manifest.presets[0];
    press(pBtns, pBtns.find(b => b.dataset.man === p.id));
    pTitle.innerHTML = md(p.title);
    pSrcName.textContent = p.input_title;
    pSrcCode.textContent = p.input;
    pCm.innerHTML = p.configmap.map(v => `<code>${esc(v)}</code>`).join("");
    pSec.innerHTML = p.secrets.map(v => `<code>${esc(v)}</code>`).join("");
    pCap.innerHTML = md(p.note);
  };
  pBtns.forEach(b => { b.onclick = () => pickPreset(b.dataset.man); });
  pickPreset(FACTS.manifest.presets[0].id);

  $("#uri-table tbody").innerHTML = FACTS.manifest.uris.map(u => `<tr>
    <td data-l="Output sink">${md(u.sink)}</td>
    <td data-l="Asset URI pattern">${md(u.pattern)}</td>
    <td data-l="Derived URI">${md(u.example)}</td>
    <td data-l="Logical name">${md(u.logical_name)}</td>
  </tr>`).join("");
}

/* 8. CLI command effect matrix */
{
  const head = $("#mx-table thead");
  const body = $("#mx-table tbody");
  const detail = $("#cmd-detail");
  const fx = FACTS.commands.effects;

  head.innerHTML = `<tr><th>Command</th>${fx.map(e => `<th><span>${esc(e.label)}</span></th>`).join("")}</tr>`;
  let html = "";
  let lastGroup = "";
  for (const row of FACTS.commands.rows) {
    if (row.group !== lastGroup) {
      lastGroup = row.group;
      html += `<tr class="grp"><td colspan="${fx.length + 1}">${esc(lastGroup)}</td></tr>`;
    }
    html += `<tr class="pick" data-cmd="${esc(row.id)}"><td><button type="button" data-cmd="${esc(row.id)}" aria-pressed="false">etl ${esc(row.id)}</button></td>${fx.map(e => {
      const v = row.fx[e.id];
      if (!v) return "<td></td>";
      return `<td><span class="dot${v === "always" ? " f" : ""}"${e.role ? ` data-role="${esc(e.role)}"` : ""} title="${esc(e.label)}: ${v === "always" ? "always" : "conditional"}"></span></td>`;
    }).join("")}</tr>`;
  }
  body.innerHTML = html;

  const pickCmd = id => {
    const row = FACTS.commands.rows.find(r => r.id === id) || FACTS.commands.rows[0];
    $$("tr.pick", body).forEach(tr => tr.classList.toggle("sel", tr.dataset.cmd === row.id));
    $$("button[data-cmd]", body).forEach(b => b.setAttribute("aria-pressed", String(b.dataset.cmd === row.id)));
    detail.innerHTML = `
      <h3>etl ${esc(row.id)}</h3>
      <p>${md(row.summary)}</p>
      <pre>${esc(row.syntax)}</pre>
      <dl>
        <dt>Exit codes</dt><dd>${md(row.exits)}</dd>
        <dt>Python API</dt><dd>${md(row.python)}</dd>
      </dl>`;
  };
  pickable(body, "data-cmd", pickCmd);
  pickCmd("run");
}

/* 9. Verification ladder and import boundary */
{
  $("#ladder tbody").innerHTML = FACTS.checks.ladder.map(l => `<tr>
    <td data-l="Level"><span class="lad" data-role="${esc(l.role)}">${esc(l.level)}</span></td>
    <td data-l="Runs on">${md(l.runs_on)}</td>
    <td data-l="Proves">${md(l.proves)}</td>
    <td data-l="Leaves unproven">${md(l.misses)}</td>
  </tr>`).join("");

  const modColsEl = $("#mod-cols");
  if (modColsEl) {
    const allowedCount = FACTS.checks.modules.filter(m => m.allowed).length;
    const forbiddenCount = FACTS.checks.modules.length - allowedCount;
    modColsEl.setAttribute("aria-label", `Import boundary across ${FACTS.checks.modules.length} module groups: ${allowedCount} pure core groups allowed in job.py, ${forbiddenCount} framework I/O and external driver groups forbidden.`);
  }
  const cols = {
    pure: $("#mod-pure"),
    io: $("#mod-io"),
    ext: $("#mod-ext"),
  };
  const modCap = $("#mod-cap");
  for (const m of FACTS.checks.modules) {
    cols[m.group].insertAdjacentHTML("beforeend", `<button class="mod-btn" data-mod="${esc(m.id)}"${m.role ? ` data-role="${esc(m.role)}"` : ""} aria-pressed="false">${esc(m.name)}</button>`);
  }
  const modBtns = $$(".mod-btn");

  const pickMod = id => {
    const m = FACTS.checks.modules.find(x => x.id === id) || FACTS.checks.modules[0];
    press(modBtns, modBtns.find(b => b.dataset.mod === m.id));
    const badge = m.allowed
      ? `<span class="tag" data-role="pure">Allowed in job.py</span>`
      : `<span class="tag" data-role="bad">Forbidden in job.py</span>`;
    modCap.innerHTML = `${badge} <strong><code>${esc(m.name)}</code></strong>. ${md(m.note)}`;
  };
  modBtns.forEach(b => { b.onclick = () => pickMod(b.dataset.mod); });
  pickMod(FACTS.checks.modules[0].id);
}

Kit.toc();
Kit.footer($("footer"), FACTS);
}
