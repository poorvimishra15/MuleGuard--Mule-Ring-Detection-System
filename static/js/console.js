/* ==========================================================================
   console.js — live detection console
   Thin client. All detection and enforcement happens server-side; this polls
   /api/poll and renders. Helpers come from common.js.
   ========================================================================== */

'use strict';

const WATCH_SPEED = 15;   // simulated seconds per real second while watching an injection

const S = {
  cursor: 0,
  rows: [],
  maxRows: 400,
  onlyFlagged: false,
  follow: true,
  polling: false,
  lastFrozen: 0,
  configDirty: false,
};

const VERDICT = {
  PASS:                 { cls: '',          dot: 'vd-pass',   label: 'passed' },
  BLOCK_ON_DETECTION:   { cls: 'v-block',   dot: 'vd-block',  label: 'BLOCKED — frozen now', short: 'BLOCKED · froze here' },
  REJECT_SOURCE_FROZEN: { cls: 'v-reject',  dot: 'vd-reject', label: 'rejected — sender frozen', short: 'rejected · frozen' },
  REJECT_TARGET_FROZEN: { cls: 'v-reject',  dot: 'vd-reject', label: 'rejected — payee frozen', short: 'rejected · payee' },
};

/* ── tape ──────────────────────────────────────────────────────────────── */

function rowHtml(r, isNew) {
  const v = VERDICT[r.verdict] || VERDICT.PASS;
  const tags = (r.ring_id ? `<span class="tag tag-ring">${esc(r.ring_id)}</span>` : '')
             + (r.injected ? '<span class="tag tag-inj">inj</span>' : '');
  const who = r.verdict === 'PASS' ? r.target_account : r.source_account;
  return `<div class="tape-row ${v.cls} ${isNew ? 'is-new' : ''}" data-acc="${esc(who)}">
    <span>${esc(r.timestamp)}</span>
    <span>${esc(r.source_account)}</span>
    <span>${esc(r.target_account)}</span>
    <span class="num">${num(r.amount)}</span>
    <span>${esc(r.channel)}</span>
    <span><span class="vd ${v.dot}">${v.label}</span>${tags}</span>
  </div>`;
}

function renderTape(fresh) {
  const tape = $('#tape');
  if (S.rows.length) $('#tapeEmpty')?.remove();
  const keep = (r) => !S.onlyFlagged || r.verdict !== 'PASS' || r.is_laundering;

  if (fresh.length && fresh.length < 60 && tape.children.length) {
    const frag = document.createElement('div');
    frag.innerHTML = fresh.filter(keep).map((r) => rowHtml(r, true)).join('');
    while (frag.firstChild) tape.appendChild(frag.firstChild);
    while (tape.children.length > S.maxRows) tape.removeChild(tape.firstChild);
  } else {
    tape.innerHTML = S.rows.filter(keep).slice(-S.maxRows).map((r) => rowHtml(r, false)).join('')
      || '<div class="empty">No transactions match this filter yet.</div>';
  }
  if (S.follow) tape.scrollTop = tape.scrollHeight;
}

/* ── panels ────────────────────────────────────────────────────────────── */

function renderSummary(d) {
  const s = d.summary;
  $('#cClock').textContent = d.clock;
  $('#cProcessed').textContent = num(s.processed);
  $('#cPassed').textContent = num(s.passed);
  $('#cWatch').textContent = num(s.watch_count);
  $('#cFrozen').textContent = num(s.frozen_count);
  $('#cRejected').textContent = num(s.rejected + s.blocked_on_detection);
  $('#cStopped').textContent = money(s.laundering_value_stopped);
  $('#cProgress').style.width = `${d.progress_pct}%`;

  const state = $('#cState');
  const label = d.finished ? 'STREAM ENDED' : d.running ? 'LIVE' : 'PAUSED';
  state.className = `pill ${d.running ? 'pill-green' : d.finished ? 'pill-violet' : 'pill-grey'}`;
  state.innerHTML = `<span class="livedot ${d.running ? 'is-live' : ''}"></span> ${label}`;

  $('#oSeen').textContent = num(s.laundering_seen);
  $('#oStopped').textContent = num(s.laundering_stopped);
  $('#oMissed').textContent = num(s.laundering_missed);
  $('#oValStopped').textContent = money(s.laundering_value_stopped);
  $('#oValMissed').textContent = money(s.laundering_value_missed);
  $('#oFalse').textContent = num(s.false_freezes);

  if (s.laundering_seen > 0) {
    $('#outcomeNote').innerHTML = s.frozen_count
      ? `Of ${s.laundering_seen} labelled fraud transactions seen, <b>${s.laundering_stopped}</b> were stopped
         and ${s.laundering_missed} settled before the pattern was visible.
         ${s.false_freezes === 0
            ? 'No legitimate account has been frozen.'
            : `<b style="color:var(--red)">${s.false_freezes}</b> legitimate accounts were frozen in error.`}`
      : `${s.laundering_seen} fraud transactions seen, nothing frozen yet — the fan-out threshold
         has not been crossed.`;
  }

  if (!S.configDirty) syncSpeed(d.speed);
}

function syncSpeed(speed) {
  if (speed == null || document.activeElement === $('#rSpeed')) return;
  $('#rSpeed').value = speed;
  $('#oSpeed').textContent = `${Math.round(speed)}×`;
}

function renderAlerts(alerts) {
  const host = $('#alerts');
  if (!alerts.length) { host.innerHTML = '<div class="empty">No alerts yet.</div>'; return; }
  host.innerHTML = alerts.map((a) => {
    const c = a.conditions || {};
    const pill = { WATCH: 'pill-amber', FREEZE: 'pill-red', CYCLE: 'pill-violet', DETECT: 'pill-grey' }[a.kind] || 'pill-grey';
    return `<div class="alert-card alert-${a.kind.toLowerCase()}" data-acc="${esc(a.account)}">
      <div class="alert-top">
        <span class="pill ${pill}">${esc(a.kind)}</span>
        <span class="alert-time">${esc(a.timestamp)}</span>
      </div>
      <div class="alert-head">${esc(a.headline)}</div>
      <div class="alert-text">${esc(a.detail)}</div>
      <div class="cond-chips">
        <span class="cond-chip ${c.dormancy_breach ? 'is-on' : ''}">DORMANCY</span>
        <span class="cond-chip ${c.rapid_fanout ? 'is-on' : ''}">FAN-OUT</span>
        <span class="cond-chip ${c.cyclic_path ? 'is-on' : ''}">CYCLE</span>
      </div>
    </div>`;
  }).join('');
}

function renderWatchlist(list) {
  $('#watchCount').textContent = list.length;
  const host = $('#watchlist');
  if (!list.length) { host.innerHTML = '<div class="empty" style="padding:18px">Nothing under watch.</div>'; return; }
  host.innerHTML = list.map((w) => {
    const pct = Math.min(w.targets_so_far / Math.max(w.targets_needed, 1), 1) * 100;
    return `<div data-acc="${esc(w.account)}" style="padding:9px 0;border-bottom:1px solid var(--line);cursor:pointer">
      <div style="display:flex;align-items:center;gap:9px;margin-bottom:5px">
        <span class="acc-link">${esc(w.account)}</span>
        <span class="mono" style="margin-left:auto;font-size:11px;color:var(--ink-3)">
          ${w.targets_so_far}/${w.targets_needed} tgt · ${w.dispersed_pct}%
        </span>
      </div>
      <div class="progress" style="margin:0;height:4px"><div class="progress-fill" style="width:${pct}%"></div></div>
    </div>`;
  }).join('');
}

function renderFrozen(list) {
  $('#frozenCount').textContent = list.length;
  const host = $('#frozen');
  if (!list.length) { host.innerHTML = '<div class="empty">No accounts frozen.</div>'; return; }
  host.innerHTML = list.map((f) => `
    <div class="alert-card alert-freeze" data-acc="${esc(f.account)}">
      <div class="alert-top">
        <span class="acc-link">${esc(f.account)}</span>
        <span class="alert-time">froze ${esc(f.frozen_at)}</span>
      </div>
      <div class="alert-text mono" style="font-size:11px">
        idle ${num(f.dormancy_days)}d · inflow ${f.inflow_ratio}× · fan-out ${f.distinct_targets}
        · dispersed ${f.dispersed_pct}% · cycle ${f.cycle ? 'yes' : 'not formed'}
      </div>
      <div style="margin-top:7px;font-size:11.5px;font-weight:700;color:${f.blocked_attempts ? 'var(--red)' : 'var(--ink-3)'}">
        ${f.blocked_attempts
          ? `▌ blocked ${f.blocked_attempts} further transfer${f.blocked_attempts === 1 ? '' : 's'} · ${money(f.blocked_value)}`
          : '▌ no further attempts yet'}
      </div>
    </div>`).join('');
}

/* ── polling ───────────────────────────────────────────────────────────── */

function applyPoll(d) {
  if (d.transactions && d.transactions.length) {
    S.rows.push(...d.transactions);
    if (S.rows.length > S.maxRows * 2) S.rows = S.rows.slice(-S.maxRows);
    S.cursor = d.cursor;
    renderTape(d.transactions);
  } else if (d.cursor < S.cursor) {
    S.cursor = d.cursor;
    S.rows = [];
    $('#tape').innerHTML = '<div class="empty" id="tapeEmpty">Stream reset. Press <b>Play</b>.</div>';
  }

  renderSummary(d);
  renderAlerts(d.alerts || []);
  renderWatchlist(d.watchlist || []);
  renderFrozen(d.frozen || []);

  const n = (d.frozen || []).length;
  if (n > S.lastFrozen) {
    const f = d.frozen[0];
    toast(`${f.account} FROZEN — ${f.distinct_targets} targets, ${f.dispersed_pct}% dispersed`, 'warn');
  }
  S.lastFrozen = n;
}

async function poll() {
  if (S.polling) return;
  S.polling = true;
  try { applyPoll(await api(`/api/poll?since=${S.cursor}`)); }
  catch (err) { toast(`poll failed: ${err.message}`, 'err'); }
  finally { S.polling = false; }
}

async function control(action, extra) {
  try { applyPoll(await post('/api/control', { action, ...extra })); }
  catch (err) { toast(err.message, 'err'); }
}

/* ── wiring ────────────────────────────────────────────────────────────── */

function showResult(sel, html, ok) {
  const el = $(sel);
  el.innerHTML = html;
  el.className = `result-box is-on ${ok ? 'is-ok' : 'is-err'}`;
}

function bindRange(range, out, fmt) {
  const r = $(range);
  const sync = () => { $(out).textContent = fmt(r.value); };
  r.addEventListener('input', sync);
  sync();
}

function wire() {
  $('#bPlay').addEventListener('click', () => { control('play'); toast('stream running'); });
  $('#bPause').addEventListener('click', () => { control('pause'); toast('paused'); });
  $('#bStep1').addEventListener('click', () => control('step', { count: 1 }));
  $('#bStep25').addEventListener('click', () => control('step', { count: 25 }));
  $('#bSkip').addEventListener('click', async () => {
    try {
      const d = await post('/api/control', { action: 'skip' });
      applyPoll(d);
      toast(d.skipped ? `jumped to ${d.ring_id} at ${d.at}` : d.reason, d.skipped ? '' : 'warn');
    } catch (err) { toast(err.message, 'err'); }
  });
  $('#bReset').addEventListener('click', () => {
    S.rows = []; S.cursor = 0; S.lastFrozen = 0;
    $('#tape').innerHTML = '<div class="empty" id="tapeEmpty">Stream reset. Press <b>Play</b> to begin.</div>';
    control('reset');
    toast('stream reset');
  });

  $('#rSpeed').addEventListener('input', (e) => {
    S.configDirty = true;
    $('#oSpeed').textContent = `${e.target.value}×`;
  });
  $('#rSpeed').addEventListener('change', (e) => {
    S.configDirty = false;
    control('speed', { speed: Number(e.target.value) });
  });

  $('#cOnlyFlagged').addEventListener('change', (e) => { S.onlyFlagged = e.target.checked; renderTape([]); });
  $('#cFollow').addEventListener('change', (e) => { S.follow = e.target.checked; });

  bindRange('#rTargets', '#oTargets', (v) => v);
  bindRange('#rGap', '#oGap', (v) => `${v}s`);
  bindRange('#rMult', '#oMult', (v) => `${v}×`);
  bindRange('#rPost', '#oPost', (v) => v);

  $('#bInject').addEventListener('click', async () => {
    const btn = $('#bInject');
    btn.disabled = true;
    try {
      const d = await post('/api/inject/ring', {
        account: $('#iAccount').value.trim() || null,
        targets: Number($('#rTargets').value),
        leg_gap_seconds: Number($('#rGap').value),
        inflow_multiple: Number($('#rMult').value),
        post_freeze_attempts: Number($('#rPost').value),
      });
      showResult('#injectResult',
        `<b>${esc(d.ring_id)}</b> queued → ${esc(d.account)}\n`
        + `idle ${num(d.dormancy_days)}d · median ${money(d.median_balance)}\n`
        + `inflow ${money(d.inflow)} (${d.inflow_multiple}×) from ${esc(d.origin)}\n`
        + `${d.targets} fan-out legs + ${d.post_freeze_attempts} post-freeze attempts\n`
        + `runs ${esc(d.starts_at)} → ${esc(d.ends_at)}\n\n${esc(d.expected)}`, true);
      toast(`${d.ring_id} injected → ${d.account} — slowed to ${WATCH_SPEED}× so you can watch`, 'warn');
      // A ring unfolds over ~4 simulated minutes; at 60x that is a blink and the
      // freeze is the thing worth seeing. The slider still overrides this.
      await control('speed', { speed: WATCH_SPEED });
      control('play');
    } catch (err) {
      showResult('#injectResult', esc(err.message), false);
    } finally {
      btn.disabled = false;
    }
  });

  $('#bSend').addEventListener('click', async () => {
    try {
      const d = await post('/api/inject/single', {
        source: $('#mSource').value,
        target: $('#mTarget').value,
        amount: Number($('#mAmount').value),
        channel: $('#mChannel').value,
      });
      showResult('#sendResult', `${esc(d.txn_id)} queued for ${esc(d.at)}\n${esc(d.expected)}`, true);
      toast(d.source_frozen ? 'queued — sender is frozen, expect rejection' : 'transaction queued');
    } catch (err) {
      showResult('#sendResult', esc(err.message), false);
    }
  });

  // Any account reference anywhere on the page opens its detail page.
  document.addEventListener('click', (e) => {
    const holder = e.target.closest('[data-acc]');
    if (holder) location.href = `/accounts/${encodeURIComponent(holder.dataset.acc)}`;
  });

  document.addEventListener('keydown', (e) => {
    if (e.target.matches('input, select, textarea')) return;
    if (e.key === ' ') { e.preventDefault(); control($('#cState').textContent.includes('LIVE') ? 'pause' : 'play'); }
    if (e.key === 's') control('step', { count: 1 });
    if (e.key === 'i') $('#bInject').click();
  });
}

wire();
poll();
setInterval(poll, 450);
