/* ==========================================================================
   common.js — shared helpers, chart defaults, sidebar badges
   Loaded on every page. Page-specific logic lives in its own file.
   ========================================================================== */

'use strict';

const $  = (s, r = document) => r.querySelector(s);
const $$ = (s, r = document) => Array.from(r.querySelectorAll(s));

const NF = new Intl.NumberFormat('en-IN');
const num = (n) => NF.format(Math.round(Number(n) || 0));
const dec = (n, d = 1) => (Number(n) || 0).toFixed(d);

function money(n) {
  const v = Number(n) || 0;
  if (Math.abs(v) >= 1e7) return `₹${(v / 1e7).toFixed(2)} Cr`;
  if (Math.abs(v) >= 1e5) return `₹${(v / 1e5).toFixed(2)} L`;
  return `₹${num(v)}`;
}
const moneyFull = (n) => `₹${num(n)}`;

function esc(s) {
  return String(s ?? '').replace(/[&<>"']/g, (c) =>
    ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
}

/* ── palette, kept in step with app.css ────────────────────────────────── */

const C = {
  violet: '#6D4AFF', violet200: '#C9BDFF', violet50: '#F0ECFF',
  orange: '#F07B3F', amber: '#F7C948', green: '#1F9D6B', red: '#E0484D',
  blue: '#3E7BD4', teal: '#2BA6A0',
  ink: '#1C1B2E', ink2: '#605D78', ink3: '#9A97AE',
  line: '#ECEAF6', line2: '#DEDAEE',
};
const SERIES = [C.violet, C.orange, C.amber, C.teal, C.blue, C.violet200];

/* ── Chart.js setup ────────────────────────────────────────────────────── */

const HAS_CHART = typeof Chart !== 'undefined';

if (HAS_CHART) {
  Chart.defaults.font.family = "'Plus Jakarta Sans', system-ui, sans-serif";
  Chart.defaults.font.size = 11;
  Chart.defaults.color = C.ink3;
  Chart.defaults.maintainAspectRatio = false;
  Chart.defaults.animation.duration = 500;
  Chart.defaults.plugins.legend.display = false;
}

const TIP = {
  backgroundColor: C.ink,
  titleColor: '#fff',
  bodyColor: '#DDDAEC',
  cornerRadius: 9,
  padding: 11,
  boxWidth: 8,
  boxHeight: 8,
  usePointStyle: true,
  titleFont: { family: "'Plus Jakarta Sans'", size: 12, weight: '700' },
  bodyFont: { family: "'IBM Plex Mono', monospace", size: 11 },
};

const GRID  = { color: C.line, drawTicks: false };
const NOGRID = { display: false };
const TICK  = { font: { family: "'IBM Plex Mono', monospace", size: 10 }, color: C.ink3 };

/* Log axes generate ticks at awkward values; label only clean decade steps. */
function logTick(value, _i, ticks) {
  const exp = Math.floor(Math.log10(value));
  const mant = value / 10 ** exp;
  const allowed = (ticks && ticks.length > 24) ? [1] : [1, 2, 5];
  return allowed.some((m) => Math.abs(mant - m) < 0.01) ? num(value) : '';
}

const charts = {};

function draw(id, config) {
  const el = document.getElementById(id);
  if (!el) return null;
  if (!HAS_CHART) { chartFallback(el); return null; }
  try {
    if (charts[id]) charts[id].destroy();
    charts[id] = new Chart(el.getContext('2d'), config);
    return charts[id];
  } catch (err) {
    console.error(`chart ${id}:`, err);
    chartFallback(el, err.message);
    return null;
  }
}

function chartFallback(canvas, reason) {
  const box = canvas.parentElement;
  if (!box || box.querySelector('.chart-fallback')) return;
  const d = document.createElement('div');
  d.className = 'chart-fallback';
  d.textContent = reason
    ? `Chart unavailable: ${reason}`
    : 'Chart library did not load — the figures on this page are unaffected.';
  box.appendChild(d);
  canvas.style.display = 'none';
}

/* ── toast ─────────────────────────────────────────────────────────────── */

let toastTimer = null;
function toast(msg, level = '') {
  const el = $('#toast');
  if (!el) return;
  el.textContent = msg;
  el.className = `toast is-on ${level ? 'is-' + level : ''}`;
  clearTimeout(toastTimer);
  toastTimer = setTimeout(() => { el.className = 'toast'; }, 4200);
}

/* ── fetch ─────────────────────────────────────────────────────────────── */

async function api(url, options) {
  const res = await fetch(url, { headers: { 'Content-Type': 'application/json' }, ...options });
  const body = await res.json().catch(() => ({ error: `HTTP ${res.status}` }));
  if (!res.ok || body.error) throw new Error(body.error || `HTTP ${res.status}`);
  return body;
}
const post = (url, payload) => api(url, { method: 'POST', body: JSON.stringify(payload || {}) });

/* ── sidebar badges + clock, polled on every page ──────────────────────── */

async function refreshBadges() {
  try {
    const d = await api('/api/status');
    const clock = $('#topClock');
    if (clock) clock.textContent = d.clock;

    const f = $('#navFrozen');
    if (f) {
      f.textContent = d.frozen;
      f.style.display = d.frozen ? '' : 'none';
    }
    const a = $('#navAlerts');
    if (a) {
      a.textContent = d.alerts;
      a.style.display = d.alerts ? '' : 'none';
    }

    // The sidebar card is server-rendered at page load, so it goes stale the
    // moment the stream starts. Keep it honest from the same poll.
    const pt = $('#promoTitle');
    if (pt) pt.textContent = d.running ? 'Stream is running' : 'Stream is idle';
    const px = $('#promoText');
    if (px && d.processed > 0) {
      px.textContent = `${num(d.processed)} transactions screened so far`
        + (d.frozen ? ` \u00B7 ${d.frozen} account${d.frozen === 1 ? '' : 's'} frozen.` : '.');
    }
  } catch { /* a badge failing is not worth interrupting the page for */ }
}

document.addEventListener('DOMContentLoaded', () => {
  refreshBadges();
  setInterval(refreshBadges, 3000);
});
